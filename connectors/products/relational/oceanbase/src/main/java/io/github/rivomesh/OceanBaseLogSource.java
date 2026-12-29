package io.github.rivomesh;

import io.github.rivomesh.api.*;
import io.github.rivomesh.cdc.*;
import java.nio.file.*;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;

/** Explicit, bounded single-table libobcdc capture. A spool epoch is never rotated in place. */
public final class OceanBaseLogSource implements JournalBoundSource, ReplicationProfile.BoundCapture {
    private final MysqlCatalogSnapshot base;
    private final CaptureProvider.Context context;
    private final TableSchema table;
    private final Path file;
    private final String database, schema, identity, epoch, binding, server;
    private final long tenant;
    private volatile String generation;

    public OceanBaseLogSource(MysqlCatalogSnapshot base,CaptureProvider.Context context)throws Exception {
        this.base=base;
        this.context=context;
        String prefix="rivomesh.obcdc."+context.settings().clusterId()+".";
        file=Path.of(required(prefix+"directory")).resolve("events");
        epoch=required(prefix+"epoch");
        server=required(prefix+"serverUuid");
        tenant=Long.parseLong(required(prefix+"tenantId"));
        var tables=base.discover();
        if(tables.size()!=1 || tenant<=1 || !file.isAbsolute())throw gap();
        table=tables.getFirst();
        database=required(prefix+"tenant")+"."+table.database;
        if((table.columns.size()!=2 && table.columns.size()!=3) || !table.primaryKey.equals(List.of(table.columns.getFirst().name))
                || !"int".equals(table.properties.get("mysql.type."+table.columns.getFirst().name))
                || table.columns.getFirst().sourceType.toLowerCase(Locale.ROOT).contains("unsigned")
                || !"varchar".equals(table.properties.get("mysql.type."+table.columns.get(1).name)))throw gap();
        if(table.columns.size()==3 && !"decimal(12,2)".equals(table.columns.getLast().sourceType))throw gap();
        schema=Codec.sha256(Codec.encode(table));
        identity=base.position().getPayload().get("identity");
        binding=Codec.sha256(Codec.encode(List.of(context.settings().clusterId(),epoch,server,tenant,database,schema,identity)));
    }
    private static String required(String key){
        var value=System.getProperty(key);
        if(value==null || value.isBlank())throw new IllegalStateException("OBCDC_CONFIG_REQUIRED "+key);
        return value;
    }
    private static IllegalStateException gap(){return new IllegalStateException("OBCDC_BOUNDARY");}
    public String captureRouteId(){return "OBCDC_V1";}
    public void bindGeneration(String value){generation=Objects.requireNonNull(value);}
    public String type(){return base.type();}
    public List<TableSchema> discover(){return List.of(table);}
    public SnapshotStructure projectedSnapshotStructure(){return base.projectedSnapshotStructure();}
    public void requireSeparateDatabase(String d,String url,String u,String p){base.requireSeparateDatabase(d,url,u,p);}
    public void close(){base.close();}

    private SourcePosition at(long scn,String digest){
        return new SourcePosition(1,type(),binding,Map.of("commit",Long.toString(scn),"prefix",digest));
    }
    private long commit(SourcePosition p){
        long n=Long.parseLong(p.getPayload().get("commit"));
        String digest=p.getPayload().get("prefix");
        if(n<1000 || digest==null || !digest.matches("[a-f0-9]{64}") || !at(n,digest).equals(p))throw gap();
        return n;
    }
    public void validateCheckpoint(SourcePosition p){commit(p);}
    public boolean covers(SourcePosition p,SourcePosition q){
        return commit(p)>commit(q) || p.equals(q);
    }
    public boolean includes(SourcePosition p,String id){
        return id.startsWith(binding+"/") && commit(p)>=Long.parseLong(id.split("/")[1]);
    }

    // Re-validate the entire retained prefix before exposing any new transaction.
    private List<SourceTransaction> scan()throws Exception{
        if(!file.equals(file.toRealPath()) || !Files.isRegularFile(file,LinkOption.NOFOLLOW_LINKS)
                || System.currentTimeMillis()-Files.getLastModifiedTime(file).toMillis()>90000)throw gap();
        byte[] bytes;
        int limit=16*1024*1024;
        try(var in=Files.newInputStream(file,LinkOption.NOFOLLOW_LINKS)){bytes=in.readNBytes(limit+1);}
        if(bytes.length>limit)throw gap();
        var md=MessageDigest.getInstance("SHA-256");
        var lines=new ArrayList<String>();
        var hashes=new ArrayDeque<String>();
        int end=0, start=0;
        for(int i=0;i<bytes.length;i++){
            if(bytes[i]!=10)continue;
            if(i-start>1024 || lines.size()>=30000)throw gap();
            String line=new String(bytes,start,i-start,StandardCharsets.US_ASCII);
            md.update(bytes,start,i-start+1);
            start=i+1;
            if(line.equals("HEARTBEAT"))continue;
            lines.add(line);
            if(line.startsWith("EVENT 7 ")){
                end=lines.size();
                hashes.add(HexFormat.of().formatHex(((MessageDigest)md.clone()).digest()));
            }
        }
        if(end==0)throw gap();
        var result=new ArrayList<SourceTransaction>();
        OceanBaseCdcReader.read(binding,tenant,epoch,table,null,0,lines.subList(0,end),tx->{
            long scn=Long.parseLong(tx.position.getPayload().get("commit"));
            tx.position=at(scn,hashes.remove());
            tx.id=binding+"/"+scn;
            tx.streamGeneration=Objects.requireNonNullElse(generation,binding);
            int index=0;
            for(var change:tx.changes)change.eventId=tx.id+"/"+index++;
            tx.validate();
            result.add(tx);
        },database,context.maxRows());
        return result;
    }
    private SourcePosition read(List<List<Cell>> rows)throws Exception{
        if(!identity.equals(base.position().getPayload().get("identity")))throw gap();
        var head=scan().getLast().position;
        try(var db=MysqlCatalogSnapshot.open(context.settings().login());var q=db.createStatement()){
            q.setQueryTimeout(20);
            try(var r=q.executeQuery("SELECT @@server_uuid,effective_tenant_id()")){
                if(!r.next() || !server.equals(r.getString(1)) || tenant!=r.getLong(2))throw gap();
            }
            if(!schema.equals(Codec.sha256(Codec.encode(base.describe(db,table.database,table.name)))))throw gap();
            if(rows!=null){
                String name=MysqlTableRows.quote(table.database)+"."+MysqlTableRows.quote(table.name);
                try(var r=q.executeQuery("SELECT "+MysqlTableRows.readColumns(table)+" FROM "+name+
                        " AS OF SNAPSHOT "+commit(head)+" ORDER BY 1 LIMIT 10001")){
                    while(r.next()){
                        if(rows.size()>=10000 || r.getBytes(2)!=null && r.getBytes(2).length>32)throw gap();
                        var row=new ArrayList<Cell>();
                        for(int i=0;i<table.columns.size();i++) row.add(MysqlTableRows.jdbc(table,i,r,i+1));
                        rows.add(row);
                    }
                }
            }
        }
        return head;
    }
    public SourcePosition position()throws Exception{return read(null);}
    public Snapshot snapshot(TableSchema t)throws Exception{
        if(!schema.equals(Codec.sha256(Codec.encode(t))))throw gap();
        var rows=new ArrayList<List<Cell>>();
        var baseline=read(rows);
        return new Snapshot(){
            int index;
            public SourcePosition baseline(){return baseline;}
            public List<List<Cell>> next(int count){int i=index;index=Math.min(rows.size(),i+count);return rows.subList(i,index);}
            public void close(){}
        };
    }
    public void validateFailover(SourcePosition p,List<SourcePosition> deps)throws Exception{checkTopology(p,deps);}
    public void checkTopology(SourcePosition p,List<SourcePosition> deps)throws Exception{
        var expected=new HashSet<>(deps);
        // A fresh journal has no checkpoint yet. Still validate the live head and every dependency.
        if(p!=null)expected.add(p);
        expected.add(position());
        for(var tx:scan())expected.remove(tx.position);
        if(!expected.isEmpty())throw gap();
    }
    public Stream stream(SourcePosition p,Receiver receiver)throws Exception{
        if(p==null)throw gap();
        checkTopology(p,List.of());
        class Tail implements Stream {
            volatile boolean stop;
            volatile Throwable failure;
            final Thread worker=Thread.ofPlatform().daemon().name("obcdc-reader").unstarted(this::run);
            void run(){
                var saved=p;
                try{
                    long size=-1;
                    while(!stop){
                        long next=Files.size(file);
                        if(next!=size){
                            position();
                            boolean matched=false;
                            for(var tx:scan()){
                                if(stop)return;
                                if(matched){
                                    receiver.committed(tx);
                                    saved=tx.position;
                                }else matched=saved.equals(tx.position);
                            }
                            if(!matched)throw gap();
                            size=next;
                        }else if(System.currentTimeMillis()-Files.getLastModifiedTime(file).toMillis()>90000)throw gap();
                        Thread.sleep(500);
                    }
                }catch(Throwable e){failure=e;}
            }
            public void check(){if(failure!=null)throw new IllegalStateException("OBCDC_STOPPED",failure);}
            public void close()throws Exception{
                stop=true;
                receiver.cancelled();
                worker.join(25000);
                if(worker.isAlive())throw gap();
            }
        }
        var tail=new Tail();
        tail.worker.start();
        return tail;
    }
}
