package io.github.rivomesh;

import io.github.rivomesh.api.*;
import io.github.rivomesh.cdc.*;
import java.sql.*;
import java.util.*;
import java.util.regex.Pattern;

/** Bounded single-table archive replay. The retained prefix starts with an empty table. */
final class DmArchiveSource implements JournalBoundSource, ReplicationProfile.BoundCapture {
    private final SourceAdapter base;
    private final NativeSnapshotProvider.Login login;
    private final TableSchema table;
    private final String magic, binding, cluster;
    private final long first, baseline;
    private final int limit;
    private volatile String generation;
    private record Row(String op,String sql){}
    private record Replay(SourcePosition start, Map<String,String> snapshot, List<SourceTransaction> tail){}
    private static IllegalStateException gap(){return new IllegalStateException("DM_LOGMNR_BOUNDARY");}

    DmArchiveSource(SourceAdapter base,CaptureProvider.Context ctx)throws Exception{
        this.base=base;
        login=ctx.settings().login();
        cluster=ctx.settings().clusterId();
        limit=ctx.maxRows();
        var tables=base.discover();
        if(tables.size()!=1 || limit<1)throw gap();
        table=tables.getFirst();
        if(!table.database.matches("[A-Z][A-Z0-9_]{0,62}")||!table.name.matches("[A-Z][A-Z0-9_]{0,62}")
                ||!table.primaryKey.equals(List.of("ID"))||table.columns.size()!=2
                ||table.column("ID")!=0||table.column("NOTE")!=1
                ||table.columns.getFirst().type!=TableSchema.Type.INT64
                ||table.columns.getLast().type!=TableSchema.Type.STRING)throw gap();
        magic=base.position().getPayload().get("system");
        String prefix="rivomesh.dm."+cluster+".";
        first=Long.parseLong(System.getProperty(prefix+"firstArchive","0"));
        baseline=Long.parseLong(System.getProperty(prefix+"baselineCommit","0"));
        if(first<=0||baseline<=0)throw gap();
        binding=Codec.sha256(Codec.encode(List.of(cluster,magic,table,first,baseline)));
        generation=binding;
    }
    public String captureRouteId(){return "DM_LOGMNR_V1";}
    public void bindGeneration(String g){generation=Objects.requireNonNull(g);}
    public String type(){return base.type();}
    public List<TableSchema> discover(){return List.of(table);}
    public void close()throws Exception{base.close();}
    public void requireSeparateDatabase(String d,String url,String u,String p)throws Exception{base.requireSeparateDatabase(d,url,u,p);}
    private SourcePosition at(long n,String hash){
        return new SourcePosition(1,type(),cluster,Map.of("protocol",captureRouteId(),"binding",binding,
                "commit",Long.toString(n),"prefix",hash));
    }
    private long commit(SourcePosition p){
        long n=Long.parseLong(p.getPayload().get("commit"));
        String hash=p.getPayload().get("prefix");
        if(n<baseline||hash==null||!hash.matches("[a-f0-9]{64}")||!at(n,hash).equals(p))throw gap();
        return n;
    }
    public void validateCheckpoint(SourcePosition p){commit(p);}
    public boolean covers(SourcePosition a,SourcePosition b){return commit(a)>commit(b)||a.equals(b);}
    public boolean includes(SourcePosition p,String id){
        return id.startsWith(binding+"/")&&Long.parseLong(id.substring(binding.length()+1))<=commit(p);
    }
    public SourcePosition position()throws Exception{return mine(null).start;}
    public void checkTopology(SourcePosition p,List<SourcePosition> deps)throws Exception{
        base.checkTopology(base.position(),List.of());
        if(!Codec.encode(base.discover()).equals(Codec.encode(List.of(table))))throw gap();
        if(p!=null)validateCheckpoint(p);
        for(var d:deps)validateCheckpoint(d);
    }
    public void validateFailover(SourcePosition p,List<SourcePosition> deps)throws Exception{
        checkTopology(p,deps);
        mine(p);
    }
    public Snapshot snapshot(TableSchema requested)throws Exception{
        if(!Codec.encode(requested).equals(Codec.encode(table)))throw gap();
        var cut=mine(null);
        // Serve the exact committed image, never mix it with a later JDBC scan.
        var rows=cut.snapshot.entrySet().iterator();
        return new Snapshot(){
            public SourcePosition baseline(){return cut.start;}
            public List<List<Cell>> next(int n){
                var result=new ArrayList<List<Cell>>();
                while(rows.hasNext()&&result.size()<n){
                    var entry=rows.next();
                    result.add(image(entry.getKey(),entry.getValue()));
                }
                return result;
            }
            public void close(){}
        };
    }
    private static List<Cell> image(String id,String note){
        return note==null?null:List.of(Cell.value(id),Cell.value(note));
    }
    private Change apply(Map<String,String> values,Row row){
        String name=Pattern.quote("\""+table.database+"\".\""+table.name+"\"");
        String id="(-?(?:0|[1-9][0-9]{0,9}))", value="'((?:[^']|''){1,80})'";
        var m=Pattern.compile(switch(row.op){
            case "INSERT" -> "INSERT INTO "+name+"\\(\"ID\", \"NOTE\"\\) VALUES\\("+id+", "+value+"\\)";
            case "UPDATE" -> "UPDATE "+name+" SET \"NOTE\" = "+value+" WHERE \"ID\" = "+id;
            case "DELETE" -> "DELETE FROM "+name+" WHERE \"ID\" = "+id;
            default -> throw gap();
        }).matcher(row.sql);
        if(!m.matches())throw gap();
        boolean update=row.op.equals("UPDATE");
        String key=Integer.toString(Integer.parseInt(m.group(update?2:1)));
        String after=row.op.equals("DELETE")?null:m.group(update?1:2).replace("''","'");
        String before=values.get(key);
        if((before==null)!=row.op.equals("INSERT"))throw gap();
        if(after==null)values.remove(key);else values.put(key,after);
        var change=new Change();
        change.operation=Change.Operation.valueOf(row.op);
        change.tableId=table.id;
        change.schemaVersion=table.version;
        change.before=image(key,before);
        change.after=image(key,after);
        return change;
    }
    private Replay mine(SourcePosition resume)throws Exception{
        long floor=resume==null?baseline:commit(resume);
        try(var db=login.jdbc().open("dm.jdbc.driver.DmDriver",login.endpoint(),login.username(),login.credential(),Map.of());
            var sql=db.createStatement()){
            sql.setQueryTimeout(30);
            DmConnectionProfile.check(db);
            if(!Codec.encode(base.discover()).equals(Codec.encode(List.of(table))))throw gap();
            try(var r=sql.executeQuery("SELECT DB_MAGIC,SF_GET_PARA_VALUE(2,'RLOG_APPEND_LOGIC') FROM V$RLOG")){
                if(!r.next()||!magic.equals(r.getString(1))||r.getInt(2)!=1)throw gap();
            }
            var files=new ArrayList<String>();
            long expected=first;
            try(var r=sql.executeQuery("SELECT ARCH_SEQ,NEXT_SEQ,PATH,DB_MAGIC FROM V$ARCH_FILE WHERE STATUS='INACTIVE' AND ARCH_SEQ>="+first+" ORDER BY ARCH_SEQ")){
                while(r.next()){
                    String path=r.getString(3);
                    if(r.getLong(1)!=expected||r.getLong(2)<expected||!magic.equals(r.getString(4))
                            ||files.size()>=64||!path.matches("/[A-Za-z0-9_./-]+[.]log")||path.contains(".."))throw gap();
                    expected=Math.incrementExact(r.getLong(2));
                    files.add(path);
                }
            }
            if(files.isEmpty())throw gap();
            for(String file:files)sql.execute("CALL DBMS_LOGMNR.ADD_LOGFILE('"+file+"',DBMS_LOGMNR.ADDFILE)");
            sql.execute("CALL DBMS_LOGMNR.START_LOGMNR(OPTIONS=>2128)");
            try(var r=sql.executeQuery("SELECT SCN,XID,OPERATION,SQL_REDO FROM V$LOGMNR_CONTENTS")){
                var pending=new HashMap<String,List<Row>>();
                var values=new TreeMap<String,String>();
                var tail=new ArrayList<SourceTransaction>();
                Replay result=null;
                String hash=binding;
                boolean found=false;
                long last=0;
                int count=0;
                while(r.next()){
                    long scn=r.getLong(1);
                    String xid=r.getString(2),op=r.getString(3);
                    if(scn<=last||++count>50000||xid==null||op==null)throw gap();
                    last=scn;
                    switch(op){
                        case "START" -> {if(pending.put(xid,new ArrayList<>())!=null)throw gap();}
                        case "INSERT","UPDATE","DELETE" -> {
                            var rows=pending.get(xid);
                            String redo=r.getString(4);
                            if(rows==null||rows.size()>=limit||redo==null||redo.length()>1024)throw gap();
                            rows.add(new Row(op,redo));
                        }
                        case "ROLLBACK" -> {if(pending.remove(xid)==null)throw gap();}
                        case "COMMIT" -> {
                            var rows=pending.remove(xid);
                            if(rows==null||rows.isEmpty())throw gap();
                            var tx=new SourceTransaction();
                            tx.id=binding+"/"+scn;
                            tx.streamGeneration=generation;
                            for(var row:rows){
                                var change=apply(values,row);
                                change.eventId=tx.id+"/"+tx.changes.size();
                                tx.changes.add(change);
                                hash=Codec.sha256(Codec.encode(List.of(hash,scn,row.op,row.sql)));
                            }
                            tx.position=at(scn,hash);
                            tx.validate();
                            if(scn==baseline)result=new Replay(tx.position,new TreeMap<>(values),tail);
                            if(scn==floor)found=resume==null||resume.equals(tx.position);
                            if(scn>floor)tail.add(tx);
                        }
                        default -> throw gap();
                    }
                }
                if(!found||result==null)throw gap();
                return result;
            }finally{sql.execute("CALL DBMS_LOGMNR.END_LOGMNR()");}
        }
    }
    public Stream stream(SourcePosition start,Receiver receiver)throws Exception{
        checkTopology(start,List.of());
        return new Stream(){
            volatile boolean stopped;
            volatile Exception failure;
            final Thread worker=Thread.ofPlatform().daemon().name("dm-archive").start(()->{
                try{
                    var durable=start;
                    while(!stopped){
                        for(var tx:mine(durable).tail){
                            if(stopped)return;
                            receiver.committed(tx);
                            durable=tx.position;
                        }
                        Thread.sleep(2000);
                    }
                }catch(Exception e){if(!stopped)failure=e;}
            });
            public void check()throws Exception{if(failure!=null)throw failure;}
            public void close()throws Exception{
                stopped=true;
                receiver.cancelled();
                worker.interrupt();
                worker.join(65000);
                if(worker.isAlive())throw gap();
            }
        };
    }
}
