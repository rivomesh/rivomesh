package io.github.rivomesh;

import io.github.rivomesh.api.*;
import io.github.rivomesh.cdc.*;
import java.sql.*;
import java.util.*;
import java.util.concurrent.*;

import static io.github.rivomesh.api.NativeSnapshotProvider.Login;

/** syscdcv1 owner session. Bootstrap requires a frozen table and an inclusive committed LSN pair. */
final class GbaseLiveSource implements JournalBoundSource, ReplicationProfile.BoundCapture {
    private final SourceAdapter base;
    private final Login login;
    private final String server, endpoint, relation, binding, epoch, schema;
    private final int limit;
    private final TableSchema table;
    private final LogDelivery positions;
    private final SourcePosition initial;
    private volatile SourcePosition last;
    private volatile String generation;

    GbaseLiveSource(SourceAdapter base,CaptureProvider.Context ctx)throws Exception {
        this.base=base;
        login=ctx.settings().login();
        limit=ctx.maxRows();
        String prefix="rivomesh.gbase8s."+ctx.settings().clusterId()+".";
        server=name(System.getProperty(prefix+"server"));
        epoch=name(System.getProperty(prefix+"epoch"));
        var tables=base.discover();
        if(tables.size()!=1 || limit<=0)throw gap();
        table=tables.getFirst();
        if(!table.primaryKey.equals(List.of("id")) || table.columns.size()!=2 ||
                table.column("id")!=0 || table.column("note")!=1)throw gap();
        String db=name(ctx.database());
        relation=db+":"+name(table.database)+"."+name(table.name);
        var url=login.endpoint();
        int slash=url.indexOf('/',"jdbc:gbasedbt-sqli://".length());
        if(slash<0 || !url.startsWith("/"+db+":",slash))throw gap();
        endpoint=url.substring(0,slash)+"/syscdcv1"+url.substring(slash+1+db.length());
        schema=Codec.sha256(Codec.encode(table));
        binding=Codec.sha256(Codec.encode(List.of(server,base.position(),relation,schema)));
        positions=new LogDelivery(type(),binding,table.qualifiedName(),epoch,table,t->{});
        initial=positions.position(System.getProperty(prefix+"restart",""),System.getProperty(prefix+"commit",""));
        validateCheckpoint(initial);
        last=initial;
    }
    private static IllegalStateException gap(){return new IllegalStateException("GBASE8S_CDC_BOUNDARY");}
    private static String name(String s){if(s==null||!s.matches("[A-Za-z][A-Za-z0-9_]{0,63}"))throw gap();return s;}
    public String captureRouteId(){return "GBASE8S_CDC_V66";}
    public void bindGeneration(String g){generation=Objects.requireNonNull(g);}
    public String type(){return base.type();}
    public List<TableSchema> discover(){return List.of(table);}
    public SnapshotStructure projectedSnapshotStructure(){return base.projectedSnapshotStructure();}
    public void requireSeparateDatabase(String d,String url,String u,String p)throws Exception{base.requireSeparateDatabase(d,url,u,p);}
    public void close()throws Exception{base.close();}
    private long commit(SourcePosition p){
        long start=Long.parseLong(p.getPayload().get("restart"));
        long end=Long.parseLong(p.getPayload().get("commit"));
        if(start<=0 || end<=start || !positions.position(""+start,""+end).equals(p))throw gap();
        return end;
    }
    public void validateCheckpoint(SourcePosition p){commit(p);}
    public boolean covers(SourcePosition p,SourcePosition q){return commit(p)>commit(q)||p.equals(q);}
    public boolean includes(SourcePosition p,String id){
        return id.startsWith(positions.origin()+"/")&&commit(p)>=Long.parseLong(id.split("/")[1]);
    }
    private void verify()throws Exception{
        var current=base.discover();
        if(current.size()!=1 || !schema.equals(Codec.sha256(Codec.encode(current.getFirst()))))throw gap();
    }
    public SourcePosition position()throws Exception{verify();return last;}
    public void checkTopology(SourcePosition p,List<SourcePosition> deps)throws Exception{
        verify();
        if(p!=null)validateCheckpoint(p);
        for(var d:deps)validateCheckpoint(d);
    }
    public void validateFailover(SourcePosition p,List<SourcePosition> deps)throws Exception{checkTopology(p,deps);}
    public Snapshot snapshot(TableSchema t)throws Exception{
        if(!schema.equals(Codec.sha256(Codec.encode(t))))throw gap();
        verify();
        try{read(initial,tx->{throw gap();},()->{throw new Anchor();},()->true);throw gap();}
        catch(Anchor confirmed){ /* the configured commit is retained */ }
        var snapshot=base.snapshot(t);
        return new Snapshot(){
            public SourcePosition baseline(){return initial;}
            public List<List<Cell>> next(int n)throws Exception{return snapshot.next(n);}
            public void close()throws Exception{snapshot.close();}
        };
    }
    private static class Anchor extends RuntimeException {}
    private static int call(Statement s,String expression)throws SQLException{
        try(var rs=s.executeQuery("execute function "+expression)){
            if(!rs.next())throw gap();
            int n=rs.getInt(1);
            if(rs.wasNull()||n<0)throw gap();
            return n;
        }
    }
    private void read(SourcePosition p,Receiver receiver,Runnable overlap,java.util.function.BooleanSupplier running)throws Exception{
        validateCheckpoint(p);
        try(var db=login.jdbc().open("com.gbasedbt.jdbc.Driver",endpoint,login.username(),login.credential(),
                Map.of("DELIMIDENT","Y","IFX_SOC_TIMEOUT","30000"));var sql=db.createStatement()){
            var api=Class.forName("com.gbasedbt.jdbc.IfxSmartBlob",true,db.getClass().getClassLoader());
            var blob=api.getConstructor(Connection.class).newInstance(db);
            var read=api.getMethod("IfxLoRead",int.class,int.class);
            int h=call(sql,"cdc_opensess('"+server+"',0,1,10,1,0)");
            try{
                call(sql,"cdc_startcapture("+h+",0,'"+relation+"','id,note',1)");
                call(sql,"cdc_activatesess("+h+","+p.getPayload().get("restart")+")");
                try{
                    long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(45);
                    boolean[] anchored={false};
                    Iterable<byte[]> blocks=()->new Iterator<>(){
                        public boolean hasNext(){return running.getAsBoolean();}
                        public byte[] next(){
                            if(!anchored[0] && System.nanoTime()>deadline)throw gap();
                            try{return (byte[])read.invoke(blob,h,65536);}
                            catch(ReflectiveOperationException e){throw new IllegalStateException("GBASE8S_CDC_READ",e);}
                        }
                    };
                    Gbase8sLogReader.read(binding,epoch,table,p,blocks,receiver,limit,()->{anchored[0]=true;overlap.run();});
                }finally{call(sql,"cdc_deactivatesess("+h+")");}
            }finally{call(sql,"cdc_closesess("+h+")");}
        }
    }
    public Stream stream(SourcePosition p,Receiver receiver)throws Exception{
        checkTopology(p,List.of());
        var ready=new CompletableFuture<Void>();
        class Tail implements Stream{
            volatile boolean stop;
            volatile Throwable failure;
            final Thread worker=Thread.ofPlatform().daemon().name("gbase8s-cdc").unstarted(this::run);
            void run(){
                try{
                    read(p,tx->{
                        if(stop)throw gap();
                        tx.streamGeneration=Objects.requireNonNullElse(generation,epoch);
                        receiver.committed(tx);
                        last=tx.position;
                    },()->{last=p;ready.complete(null);},()->!stop);
                    if(!stop)throw gap();
                }catch(Throwable e){failure=e;ready.completeExceptionally(e);}
            }
            public void check(){if(failure!=null)throw new IllegalStateException("GBASE8S_CDC_STOPPED",failure);}
            public void close()throws Exception{
                stop=true;
                receiver.cancelled();
                worker.join(35000);
                if(worker.isAlive())throw gap();
            }
        }
        var tail=new Tail();
        tail.worker.start();
        try{ready.get(60,TimeUnit.SECONDS);return tail;}
        catch(Exception e){tail.close();throw e;}
    }
}
