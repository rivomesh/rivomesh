package io.github.rivomesh.cdc;

import io.github.rivomesh.api.PublishedAppendFeed;
import io.github.rivomesh.api.SourcePosition;
import java.util.*;

/** The published table is frozen at sequence zero. A producer publishes complete batches before advancing the head. */
public final class PublishedAppendSource implements JournalBoundSource, io.github.rivomesh.api.ReplicationProfile.BoundCapture {
    @Override public String captureRouteId(){return "APPEND_FEED";}
    @Override public void validateCheckpoint(SourcePosition position){sequence(position);}
    private String generation;
    @Override public void bindGeneration(String value){
        if(generation!=null)throw new IllegalStateException("GENERATION_ALREADY_BOUND");
        generation=Objects.requireNonNull(value);
    }
    @FunctionalInterface public interface Read { List<List<String>> query(String sql,int limit)throws Exception; }
    private final SourceAdapter base;
    private final TableSchema table;
    private final String cluster,epoch,fingerprint;
    private final int maxRows;
    public interface Feed {
        List<List<String>> head(TableSchema table) throws Exception;
        List<List<String>> rows(TableSchema table,String epoch,long sequence,int limit) throws Exception;
        default String protocol(){return PublishedAppendFeed.PROTOCOL;}
    }
    private final Feed feed;
    private final SourcePosition origin;
    public PublishedAppendSource(SourceAdapter base,String cluster,int maxRows,Read read)throws Exception{
        this(base,cluster,maxRows,new Feed(){
            @Override public List<List<String>> head(TableSchema table)throws Exception{
                PublishedAppendFeed.validate(List.of(table.database),Map.of(table.database,List.of(table.name)));
                return read.query("SELECT epoch,last_seq FROM `"+table.database+"`.`rm_feed_head` WHERE table_name='"+table.name+"' LIMIT 2",2);
            }
            @Override public List<List<String>> rows(TableSchema table,String epoch,long sequence,int limit)throws Exception{
                return read.query("SELECT row_no,row_count,image_json FROM `"+table.database+"`.`rm_feed_"+table.name+
                        "` WHERE epoch='"+epoch+"' AND seq="+sequence+" ORDER BY row_no LIMIT "+limit,limit);
            }
        });
    }
    public PublishedAppendSource(SourceAdapter base,String cluster,int maxRows,Feed feed)throws Exception{
        this.base=base;
        this.cluster=cluster;
        this.feed=feed;
        this.maxRows=Math.min(1000,maxRows);
        var tables=base.discover();
        if(tables.size()!=1||maxRows<1)throw new IllegalArgumentException("CATALOG_CHANGE_TABLE_REQUIRED");
        table=tables.getFirst();
        origin=base.position();
        fingerprint=fingerprint(table);
        epoch=head().epoch;
    }
    private String fingerprint(TableSchema schema){
        String encoded=Codec.encode(schema);
        if(!PublishedAppendFeed.PROTOCOL.equals(feed.protocol()))
            encoded+="\n"+Codec.encode(new TreeMap<>(origin.getPayload()));
        return Codec.sha256(encoded);
    }
    private static IllegalStateException gap(){return new IllegalStateException("SOURCE_LOG_GAP");}
    private record Head(String epoch,long sequence){}
    // Serialize metadata reads so concurrent topology checks cannot complete out of order.
    // A lagging shard must not move an observed publication backwards within an epoch.
    private long observedHead;
    private synchronized Head head()throws Exception{
        var rows=feed.head(table);
        if(rows.size()!=1||rows.getFirst().size()!=2)throw gap();
        String id=rows.getFirst().get(0);
        if(id==null||!id.matches("[A-Za-z0-9_-]{1,64}")||epoch!=null&&!epoch.equals(id))throw gap();
        long sequence=number(rows.getFirst().get(1));
        if(sequence<observedHead)throw gap();
        observedHead=sequence;
        return new Head(id,sequence);
    }
    private static long number(String raw){
        try{
            long n=Long.parseLong(raw);
            if(n>=0&&Long.toString(n).equals(raw))return n;
        }catch(NumberFormatException ignored){}
        throw gap();
    }
    private SourcePosition at(long n){
        return new SourcePosition(1,type(),cluster,Map.of("protocol",feed.protocol(),
                "table",table.id,"schema",fingerprint,"epoch",epoch,"sequence",Long.toString(n)));
    }
    private long sequence(SourcePosition position){
        long n=number(position.getPayload().get("sequence"));
        var seal=position.getPayload().get("batchSha256");
        if(seal==null){
            if(!at(n).equals(position))throw gap(); // pre-seal checkpoint
        }else if(n==0||!seal.matches("[a-f0-9]{64}")||!sealed(n,seal).equals(position))throw gap();
        return n;
    }
    private SourcePosition sealed(long n,String digest){
        var payload=new TreeMap<>(at(n).getPayload());
        payload.put("batchSha256",digest);
        return new SourcePosition(1,type(),cluster,payload);
    }
    private void overlap(SourcePosition position)throws Exception{
        long n=sequence(position);
        if(!position.getPayload().containsKey("batchSha256"))return;
        var last=next(n-1);
        if(last==null||!last.position.equals(position))throw gap();
    }
    private String prefix(){return "append/"+table.id+"/"+epoch+"/";}
    @Override public SnapshotStructure projectedSnapshotStructure(){return base.projectedSnapshotStructure();}
    @Override public DraftReadAccess draftReadAccess(){return base.draftReadAccess();}
    @Override public void checkReadAccess()throws Exception{base.checkReadAccess();head();}
    @Override public String type(){return base.type();}
    @Override public List<TableSchema> discover(){return List.of(table);}
    @Override public SourcePosition position()throws Exception{head(); return at(0);}
    @Override public boolean covers(SourcePosition p,SourcePosition required){return sequence(p)>=sequence(required);}
    @Override public boolean includes(SourcePosition p,String id){
        if(!id.startsWith(prefix()))return false;
        long n=number(id.substring(prefix().length()));
        return n>0&&n<=sequence(p);
    }
    @Override public void validateFailover(SourcePosition captured,List<SourcePosition> dependencies)throws Exception{
        checkTopology(captured,dependencies);
        if(captured!=null){overlap(captured);next(sequence(captured));}
    }
    @Override public void checkTopology(SourcePosition captured,List<SourcePosition> dependencies)throws Exception{
        long last=head().sequence;
        if(captured!=null&&sequence(captured)>last||dependencies.stream().anyMatch(p->sequence(p)>last))throw gap();
        base.checkTopology(origin,List.of());
        var live=base.discover();
        if(live.size()!=1||!fingerprint.equals(fingerprint(live.getFirst())))throw gap();
    }
    @Override public Snapshot snapshot(TableSchema requested)throws Exception{
        if(!fingerprint.equals(fingerprint(requested)))throw gap();
        head();
        var snapshot=base.snapshot(table);
        return new Snapshot(){
            public SourcePosition baseline(){return at(0);}
            public List<List<Cell>> next(int size)throws Exception{
                var rows=snapshot.next(size);
                if(rows.isEmpty())head();
                return rows;
            }
            public void close()throws Exception{snapshot.close();}
        };
    }
    private SourceTransaction next(long previous)throws Exception{
        long last=head().sequence;
        if(last<previous)throw gap();
        if(last==previous)return null;
        long seq=previous+1;
        var rows=feed.rows(table,epoch,seq,maxRows+1);
        if(rows.isEmpty()||rows.size()>maxRows)throw gap();
        var tx=new SourceTransaction();
        tx.id=prefix()+seq;
        tx.streamGeneration=generation==null?epoch:generation;
        tx.position=sealed(seq,Codec.sha256(Codec.encode(rows)));
        for(var row:rows){
            int ordinal=tx.changes.size()+1;
            if(row.size()!=3||number(row.get(0))!=ordinal||number(row.get(1))!=rows.size())throw gap();
            var change=PublishedRowChange.decode(table,tx.id+"/"+ordinal,row.get(2));
            tx.changes.add(change);
        }
        tx.validate();
        if(head().sequence<seq)throw gap();
        return tx;
    }
    @Override public Stream stream(SourcePosition captured,Receiver receiver)throws Exception{
        overlap(captured);
        return new OrderedChangeReader(sequence(captured),receiver,this::next);
    }
    @Override public void requireSeparateDatabase(String driver,String url,String user,String password)throws Exception{
        base.requireSeparateDatabase(driver,url,user,password);
    }
    @Override public void close()throws Exception{base.close();}
}
