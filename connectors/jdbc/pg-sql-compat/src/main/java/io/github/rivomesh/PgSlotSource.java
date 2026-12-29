package io.github.rivomesh;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.api.ReplicationProfile.BoundCapture;
import io.github.rivomesh.cdc.*;
import java.sql.*;
import java.util.*;
import static io.github.rivomesh.PgSlotProtocol.require;

/** One dedicated logical slot per database. No source acknowledgement before journal durability. */
final class PgSlotSource implements JournalBoundSource,BoundCapture {
    private final PgCompatibleSnapshotSource base;
    private final PgSlotProtocol protocol;
    private final String cluster,slot,identity,qualified;
    private final TableSchema table;
    private final int limit;
    private String generation;
    private volatile long delivered;

    PgSlotSource(PgCompatibleSnapshotSource base,PgSlotProtocol protocol,String cluster,int limit)throws Exception{
        this.base=base;
        this.protocol=protocol;
        this.cluster=cluster;
        this.limit=limit;
        slot=System.getProperty("rivomesh.logical."+cluster+".slot","");
        require(slot.matches("[a-z][a-z0-9_]{0,62}"));
        var tables=base.discover();
        require(tables.size()==1);
        table=tables.getFirst();
        require(table.database.matches("[a-z][a-z0-9_]{0,62}") && table.name.matches("[a-z][a-z0-9_]{0,62}"));
        qualified="\""+table.database+"\".\""+table.name+"\"";
        require(!table.primaryKey.isEmpty() && table.columns.size()<=128);
        for(var column:table.columns) {
            require(column.name.matches("[a-z][a-z0-9_]{0,62}"));
            require(protocol.supportsOid(table.properties.get("pg.oid."+column.name)));
        }
        try(var db=base.open()){
            identity=Codec.sha256(Codec.encode(List.of(base.identity(db),table,slot,protocol.plugin(),relation(db))));
            floor(db);
        }
    }

    private String relation(Connection db)throws SQLException{
        try(var q=db.prepareStatement("""
                SELECT c.oid::text FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON c.relnamespace=n.oid
                WHERE n.nspname=? AND c.relname=? AND c.relreplident='f' AND c.relkind='r'
                AND c.relpersistence='p' AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits i
                WHERE i.inhparent=c.oid OR i.inhrelid=c.oid)
                """)){
            q.setString(1,table.database);
            q.setString(2,table.name);
            try(var r=q.executeQuery()){require(r.next());return r.getString(1);}
        }
    }

    private static long parse(String value){
        require(value!=null && value.matches("[0-9A-Fa-f]{1,8}/[0-9A-Fa-f]{1,8}"));
        var parts=value.split("/");
        long n=(Long.parseLong(parts[0],16)<<32)|Long.parseLong(parts[1],16);
        require(n>0);
        return n;
    }
    private long floor(Connection db)throws SQLException{
        try(var q=db.prepareStatement("SELECT "+protocol.confirmedColumn()+"::text FROM pg_catalog.pg_replication_slots "+
                "WHERE slot_name=? AND plugin=? AND database=current_database() AND slot_type='logical' AND restart_lsn IS NOT NULL")){
            q.setString(1,slot);
            q.setString(2,protocol.plugin());
            try(var r=q.executeQuery()){require(r.next());return parse(r.getString(1));}
        }
    }
    private long head(Connection db)throws SQLException{
        try(var q=db.createStatement();var r=q.executeQuery("SELECT pg_catalog."+protocol.headFunction()+"()::text")){
            require(r.next());return parse(r.getString(1));
        }
    }
    private void verify(Connection db)throws Exception{
        require(identity.equals(Codec.sha256(Codec.encode(List.of(base.identity(db),table,slot,protocol.plugin(),relation(db))))));
    }
    private SourcePosition at(long n){
        return new SourcePosition(1,type(),cluster,Map.of("binding",identity,"route",captureRouteId(),"lsn",""+n));
    }
    private long lsn(SourcePosition p){
        long n=Long.parseLong(p.getPayload().get("lsn"));
        require(n>0 && at(n).equals(p));
        return n;
    }
    public String type(){return base.type();}
    public String captureRouteId(){return protocol.route();}
    public void validateCheckpoint(SourcePosition p){lsn(p);}
    public void bindGeneration(String value){generation=Objects.requireNonNull(value);}
    public List<TableSchema> discover(){return List.of(table);}
    public void requireSeparateDatabase(String d,String u,String n,String p)throws Exception{base.requireSeparateDatabase(d,u,n,p);}
    public boolean includes(SourcePosition p,String id){
        return id.startsWith(identity+"/") && Long.parseLong(id.substring(identity.length()+1))<=lsn(p);
    }
    public boolean covers(SourcePosition a,SourcePosition b){return lsn(a)>=lsn(b);}
    private void check(SourcePosition p,List<SourcePosition> deps,long local)throws Exception{
        try(var db=base.open()){
            verify(db);
            long min=floor(db);
            if(p!=null)require(min<=Math.max(lsn(p),local) && lsn(p)<=head(db));
            deps.forEach(this::validateCheckpoint);
        }
    }
    public void validateFailover(SourcePosition p,List<SourcePosition> deps)throws Exception{check(p,deps,0);}
    public void checkTopology(SourcePosition p,List<SourcePosition> deps)throws Exception{check(p,deps,delivered);}
    public SourcePosition position()throws Exception{
        try(var db=base.open()){verify(db);floor(db);return at(head(db));}
    }
    public Snapshot snapshot(TableSchema selected)throws Exception{
        require(table.id.equals(selected.id));
        try(var db=base.open();var q=db.createStatement()){
            db.setAutoCommit(false);
            q.setQueryTimeout(8);
            q.execute("LOCK TABLE "+qualified+" IN SHARE MODE NOWAIT");
            verify(db);
            var baseline=at(head(db));
            var scan=base.snapshot(selected);
            return new Snapshot(){
                public SourcePosition baseline(){return baseline;}
                public List<List<Cell>> next(int n)throws Exception{return scan.next(n);}
                public void close()throws Exception{scan.close();}
            };
        }
    }

    private List<PgSlotProtocol.Frame> read(Connection db,boolean acknowledge)throws Exception{
        String fn="pg_logical_slot_"+(acknowledge?"get":"peek")+(protocol.binary()?"_binary":"")+"_changes";
        String value=protocol.binary()?"encode(payload,'hex')":"payload";
        var batch=new ArrayList<PgSlotProtocol.Frame>();
        try(var q=db.prepareStatement("SELECT pos::text, xid::text, CASE WHEN octet_length(payload)<=1048576 THEN "+value+
                " END FROM pg_catalog."+fn+"(?,NULL,1) AS events(pos,xid,payload)")){
            q.setString(1,slot);
            q.setQueryTimeout(20);
            q.setMaxRows(limit+3);
            int size=0;
            try(var r=q.executeQuery()){
                while(r.next()){
                    String payload=r.getString(3);
                    require(payload!=null && (size+=payload.length())<=8388608 && batch.size()<limit+2);
                    var f=new PgSlotProtocol.Frame(parse(r.getString(1)),r.getString(2),payload);
                    require(f.xid()!=null && (batch.isEmpty() || batch.getFirst().xid().equals(f.xid())));
                    batch.add(f);
                }
            }
        }
        return batch;
    }

    public Stream stream(SourcePosition captured,Receiver receiver)throws Exception{
        long start=lsn(captured);
        var db=base.open();
        try{
            verify(db);
            try(var q=db.prepareStatement("SELECT pg_catalog.pg_try_advisory_lock(CAST(? AS bigint))")){
                q.setLong(1,Long.parseUnsignedLong(Codec.sha256(slot).substring(0,16),16));
                try(var r=q.executeQuery()){require(r.next() && r.getBoolean(1));}
            }
            require(floor(db)<=start && start<=head(db));
            class Reader implements Stream {
                volatile boolean stopped;
                volatile Exception failure;
                final Thread thread=Thread.ofPlatform().daemon().name("logical-slot").unstarted(this::run);
                void run(){
                    long durable=start;
                    try(db){
                        while(!stopped){
                            require(floor(db)<=durable);
                            var frames=read(db,false);
                            if(frames.isEmpty()){Thread.sleep(500);continue;}
                            long end=frames.getLast().lsn();
                            var changes=protocol.decode(table,frames);
                            require(!changes.isEmpty() && changes.size()<=limit && floor(db)<=durable);
                            if(end>durable){
                                verify(db);
                                var tx=new SourceTransaction();
                                tx.id=identity+"/"+end;
                                tx.position=at(end);
                                tx.streamGeneration=Objects.requireNonNull(generation);
                                tx.changes.addAll(changes);
                                for(int i=0;i<changes.size();i++)changes.get(i).eventId=tx.id+"/"+i;
                                tx.validate();
                                if(stopped)return;
                                receiver.committed(tx);
                                delivered=durable=end;
                            }
                            if(!stopped)require(read(db,true).equals(frames));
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
            var reader=new Reader();
            reader.thread.start();
            return reader;
        }catch(Exception e){db.close();throw e;}
    }
    public void close(){base.close();}
}
