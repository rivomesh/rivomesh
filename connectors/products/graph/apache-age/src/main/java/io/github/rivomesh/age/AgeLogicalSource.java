package io.github.rivomesh.age;

import io.github.rivomesh.api.NativeSnapshotProvider.SourceSettings;
import io.github.rivomesh.api.ReplicationProfile.BoundCapture;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.*;
import java.sql.*;
import java.util.*;

/** Dedicated pgoutput publication and persistent slot for a fixed AGE graph. */
final class AgeLogicalSource implements JournalBoundSource, BoundCapture {
    static final String ROUTE="AGE_PGOUTPUT_V1";
    private final SourceSettings settings;
    private final ApacheAgeSnapshotSource base;
    private final String graph, slot, publication, binding;
    private final int limit;
    private final Map<Integer,String> labels;
    private String generation;
    private volatile long delivered;

    AgeLogicalSource(SourceSettings settings,int limit) throws Exception {
        this.settings=settings;
        this.limit=limit;
        graph=settings.namespaces().getFirst();
        String prefix="rivomesh.age."+settings.clusterId()+".";
        slot=System.getProperty(prefix+"slot","");
        publication=System.getProperty(prefix+"publication","");
        require(slot.matches("[a-z][a-z0-9_]{0,62}") && publication.matches("[a-z][a-z0-9_]{0,62}"));
        base=new ApacheAgeSnapshotSource(settings);
        try(var db=open()){
            labels=relations(db);
            binding=identity(db);
            confirmed(db);
        }
    }

    private static void require(boolean ok){
        if(!ok)throw new IllegalStateException("AGE_SLOT_PUBLICATION_OR_HISTORY_INVALID");
    }

    private Connection open()throws SQLException{return ApacheAgeJdbc.open(settings.login());}
    private Map<Integer,String> relations(Connection db)throws SQLException{
        var names=new TreeMap<Integer,String>();
        try(var q=db.prepareStatement("""
                SELECT c.oid,c.relname,c.relreplident='f' AND c.relpersistence='p'
                  AND r.prqual IS NULL AND r.prattrs IS NULL AND n.nspname=?
                  AND p.pubinsert AND p.pubupdate AND p.pubdelete AND p.pubtruncate
                  AND NOT p.pubviaroot AND NOT p.puballtables
                  AND NOT EXISTS(SELECT FROM pg_publication_namespace WHERE pnpubid=p.oid)
                FROM pg_publication p JOIN pg_publication_rel r ON r.prpubid=p.oid
                JOIN pg_class c ON c.oid=r.prrelid JOIN pg_namespace n ON n.oid=c.relnamespace
                WHERE p.pubname=?
                """)){
            q.setString(1,graph);
            q.setString(2,publication);
            try(var rows=q.executeQuery()){
                while(rows.next()){
                    require(rows.getBoolean(3));
                    names.put((int)rows.getLong(1),rows.getString(2));
                }
            }
        }
        require(!names.isEmpty() && names.size()<=128 && new HashSet<>(names.values()).equals(
                new HashSet<>(ApacheAgeJdbc.labels(db,graph).stream().map(ApacheAgeJdbc.Label::name).toList())));
        return names;
    }

    private String identity(Connection db)throws Exception{
        try(var q=db.createStatement();var rows=q.executeQuery("""
                SELECT timeline_id, current_setting('server_encoding')='UTF8' AND NOT pg_is_in_recovery()
                FROM pg_control_checkpoint()
                """)){
            require(rows.next() && rows.getBoolean(2));
            return Codec.sha256(Codec.encode(List.of(ApacheAgeJdbc.databaseIdentity(db),rows.getInt(1),
                    graph,ApacheAgeJdbc.graphId(db,graph),slot,publication,labels)));
        }
    }

    private long confirmed(Connection db)throws Exception{return confirmed(db,false);}
    private long confirmed(Connection db,boolean topology)throws Exception{
        require(labels.equals(relations(db)) && binding.equals(identity(db)));
        try(var q=db.prepareStatement("""
                SELECT (confirmed_flush_lsn-'0/0'::pg_lsn)::bigint FROM pg_replication_slots
                WHERE slot_name=? AND database=current_database() AND plugin='pgoutput'
                AND (? OR NOT active) AND NOT temporary AND wal_status IN ('reserved','extended')
                AND restart_lsn IS NOT NULL AND confirmed_flush_lsn IS NOT NULL
                """)){
            q.setString(1,slot);
            q.setBoolean(2,topology);
            try(var rows=q.executeQuery()){require(rows.next());return rows.getLong(1);}
        }
    }

    private SourcePosition at(long end){
        return new SourcePosition(1,type(),settings.clusterId(),Map.of("route",ROUTE,"binding",binding,"lsn",""+end));
    }
    private long lsn(SourcePosition p){
        long n=Long.parseLong(p.getPayload().get("lsn"));
        require(n>0 && at(n).equals(p));
        return n;
    }
    public void validateCheckpoint(SourcePosition p){lsn(p);}
    public String captureRouteId(){return ROUTE;}
    public String type(){return base.type();}
    public void bindGeneration(String id){generation=Objects.requireNonNull(id);}
    public List<TableSchema> discover(){return base.discover();}
    public void requireSeparateDatabase(String driver,String url,String user,String password)throws Exception{
        base.requireSeparateDatabase(driver,url,user,password);
    }
    public boolean includes(SourcePosition p,String id){
        return id.startsWith(binding+"/") && Long.parseLong(id.substring(binding.length()+1))<=lsn(p);
    }
    public boolean covers(SourcePosition p,SourcePosition required){return lsn(p)>=lsn(required);}
    public void validateFailover(SourcePosition p,List<SourcePosition> deps)throws Exception{
        try(var db=open()){
            long minimum=confirmed(db);
            if(p!=null)require(lsn(p)>=minimum && lsn(p)<=head(db));
            deps.forEach(this::validateCheckpoint);
        }
    }
    public void checkTopology(SourcePosition p,List<SourcePosition> deps)throws Exception{
        // Journal sampling may race our own durable acknowledgement. Startup remains strict.
        try(var db=open()){
            long floor=confirmed(db,true);
            if(p!=null)require(floor<=Math.max(lsn(p),delivered) && lsn(p)<=head(db));
            deps.forEach(this::validateCheckpoint);
        }
    }
    private static long head(Connection db)throws SQLException{
        try(var q=db.createStatement();var rows=q.executeQuery("SELECT (pg_current_wal_insert_lsn()-'0/0'::pg_lsn)::bigint")){
            require(rows.next());return rows.getLong(1);
        }
    }
    public SourcePosition position()throws Exception{
        try(var db=open()){confirmed(db);return at(head(db));}
    }
    public Snapshot snapshot(TableSchema table)throws Exception{
        require(table.id.equals(discover().getFirst().id));
        try(var db=open();var q=db.createStatement()){
            db.setAutoCommit(false);
            q.setQueryTimeout(5);
            q.execute("SET LOCAL lock_timeout='3s'");
            String targets=labels.values().stream().map(n->"ONLY "+ApacheAgeJdbc.qualified(graph,n))
                    .collect(java.util.stream.Collectors.joining(","));
            q.execute("LOCK TABLE "+targets+" IN SHARE MODE");
            confirmed(db);
            var start=at(head(db));
            // The scan pins its repeatable-read view before the short share locks are released.
            var scan=base.snapshot(table);
            return new Snapshot(){
                public SourcePosition baseline(){return start;}
                public List<List<Cell>> next(int n)throws Exception{return scan.next(n);}
                public void close()throws Exception{scan.close();}
            };
        }
    }

    private Optional<AgePgOutput.Commit> peek(Connection db)throws Exception{
        var decoder=new AgePgOutput(graph,discover().getFirst().id,labels,limit);
        try(var q=db.prepareStatement("""
                SELECT CASE WHEN octet_length(data)<=1048576 THEN data END
                FROM pg_logical_slot_peek_binary_changes(?,NULL,1,'proto_version','1','publication_names',?)
                """)){
            q.setString(1,slot);
            q.setString(2,publication);
            q.setQueryTimeout(15);
            q.setMaxRows(limit+260);
            try(var rows=q.executeQuery()){
                while(rows.next()){
                    var bytes=rows.getBytes(1);
                    require(bytes!=null);
                    var commit=decoder.accept(bytes);
                    if(commit.isPresent())return commit;
                }
            }
        }
        decoder.finish();
        return Optional.empty();
    }

    private void advance(Connection db,long end)throws SQLException{
        try(var q=db.prepareStatement("""
                SELECT (end_lsn-'0/0'::pg_lsn)::bigint FROM pg_replication_slot_advance(?,?::pg_lsn)
                """)){
            q.setString(1,slot);
            q.setString(2,Long.toHexString(end>>>32)+"/"+Long.toHexString(end&0xffffffffL));
            try(var rows=q.executeQuery()){require(rows.next() && rows.getLong(1)==end);}
        }
    }

    public Stream stream(SourcePosition captured,Receiver receiver)throws Exception{
        long start=lsn(captured);
        var db=open();
        try{
            try(var q=db.prepareStatement("SELECT pg_try_advisory_lock(hashtextextended(?,0))")){
                q.setString(1,"rivomesh/age/"+slot);
                try(var rows=q.executeQuery()){require(rows.next() && rows.getBoolean(1));}
            }
            require(confirmed(db)<=start && start<=head(db));
            class Worker implements Stream {
                volatile boolean stopped;
                volatile Exception failure;
                final Thread thread=Thread.ofPlatform().daemon().name("age-pgoutput").unstarted(this::run);
                void run(){
                    long durable=start;
                    try(db){
                        while(!stopped){
                            require(confirmed(db)<=durable);
                            var batch=peek(db);
                            if(batch.isEmpty()){Thread.sleep(300);continue;}
                            var commit=batch.get();
                            require(confirmed(db)<=durable);
                            if(commit.end()>durable){
                                var tx=new SourceTransaction();
                                tx.id=binding+"/"+commit.end();
                                tx.position=at(commit.end());
                                tx.streamGeneration=Objects.requireNonNull(generation);
                                tx.changes.addAll(commit.changes());
                                for(int i=0;i<tx.changes.size();i++)tx.changes.get(i).eventId=tx.id+"/"+i;
                                tx.validate();
                                if(stopped)return;
                                receiver.committed(tx);
                                durable=commit.end();
                                delivered=durable;
                            }
                            if(!stopped)advance(db,commit.end());
                        }
                    }catch(Exception e){if(!stopped)failure=e;}
                }
                public void check()throws Exception{if(failure!=null)throw failure;}
                public void close()throws Exception{
                    stopped=true;
                    receiver.cancelled();
                    thread.interrupt();
                    db.close();
                    thread.join(10000);
                    require(!thread.isAlive());
                }
            }
            var worker=new Worker();
            worker.thread.start();
            return worker;
        }catch(Exception e){db.close();throw e;}
    }
    public void close(){base.close();}
}
