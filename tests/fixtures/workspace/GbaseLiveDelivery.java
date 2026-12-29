import com.gbasedbt.jdbc.IfxSmartBlob;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.*;
import java.util.*;
import java.sql.*;
import io.github.rivomesh.SqlISnapshotProvider;
import io.github.rivomesh.api.CaptureProvider;
import io.github.rivomesh.api.NativeSnapshotProvider.*;

/** Feed the packaged v66 decoder directly from the live smart blob, including a receiver failure. */
class GbaseLiveDelivery extends Gbase8sLogProbe {
    static class Disconnect extends RuntimeException {}
    static final class Blocks implements Iterator<byte[]> {
        final IfxSmartBlob blob;
        final int handle;
        int remaining=20;
        Blocks(IfxSmartBlob blob,int handle){this.blob=blob;this.handle=handle;}
        public boolean hasNext(){return remaining>0;}
        public byte[] next(){
            if(remaining--<=0)throw new NoSuchElementException();
            try{return blob.IfxLoRead(handle,65536);}
            catch(Exception e){throw new IllegalStateException(e);}
        }
    }
    public static void main(String[] args)throws Exception{
        Class.forName("com.gbasedbt.jdbc.Driver");
        int port=Integer.parseInt(args[0]);
        var table=new TableSchema();
        table.database="fixture";
        table.schema="gbasedbt";
        table.name=table.id="events";
        table.columns.add(TableSchema.Column.messageField("id",TableSchema.Type.INT64,false));
        table.columns.add(TableSchema.Column.messageField("note",TableSchema.Type.STRING,false));
        table.primaryKey.add("id");
        var seen=new ArrayList<SourceTransaction>();
        for(int pass=0;pass<2;pass++){
            SourcePosition saved=pass==0?null:seen.getFirst().position;
            long restart=saved==null?0:Long.parseLong(saved.getPayload().get("restart"));
            try(var c=connect(port,"syscdcv1");var s=c.createStatement();
                var w=connect(port,"fixture");var d=w.createStatement()){
                var blob=new IfxSmartBlob(c);
                int h=call(s,"cdc_opensess('gbase01',0,1,10,1,0)");
                try{
                    call(s,"cdc_startcapture("+h+",0,'fixture:gbasedbt.events','id,note',1)");
                    call(s,"cdc_activatesess("+h+","+restart+")");
                    try{
                        if(pass==0){
                            d.executeUpdate("insert into events values(93,'start')");
                            d.executeUpdate("update events set note='retry' where id=93");
                        }else{
                            w.setAutoCommit(false);
                            d.executeUpdate("delete from events where id=93");
                            w.rollback();
                            d.executeUpdate("delete from events where id=93");
                            w.commit();
                        }
                        var blocks=new Blocks(blob,h);
                        try{
                            Gbase8sLogReader.read("gbase01","live",table,saved,()->blocks,tx->{
                                seen.add(tx);
                                if(seen.size()==2)throw new Disconnect();
                                if(seen.size()==4)blocks.remaining=0;
                            });
                            if(pass==0)throw new AssertionError("no disconnect");
                        }catch(Disconnect e){if(pass!=0)throw e;}
                    }finally{call(s,"cdc_deactivatesess("+h+")");}
                }finally{call(s,"cdc_closesess("+h+")");}
            }
        }
        if(seen.size()!=4 || !seen.get(1).position.equals(seen.get(2).position)
                || !seen.get(1).id.equals(seen.get(2).id)
                || !seen.stream().map(t->t.changes.getFirst().operation.name()).toList()
                .equals(List.of("INSERT","UPDATE","UPDATE","DELETE")))throw new AssertionError();
        System.out.println("PASS GBase live smart blob reconnect and unacknowledged update redelivery");
        if(args.length==2){
            var anchor=seen.getLast().position.getPayload();
            java.nio.file.Files.writeString(java.nio.file.Path.of(args[1]),anchor.get("restart")+" "+anchor.get("commit"));
            return;
        }
        String prefix="rivomesh.gbase8s.fixture.";
        System.setProperty(prefix+"server","gbase01");
        System.setProperty(prefix+"epoch","fixture");
        seen.getLast().position.getPayload().forEach((k,v)->System.setProperty(prefix+k,v));
        var login=new Login("jdbc:gbasedbt-sqli://127.0.0.1:"+port+"/fixture:GBASEDBTSERVER=gbase01;DB_LOCALE=zh_CN.utf8;CLIENT_LOCALE=zh_CN.utf8;DELIMIDENT=Y",
                "gbasedbt",System.getenv("USERPASS"),(d,url,u,p,props)->DriverManager.getConnection(url,u,p));
        var settings=new SourceSettings(login,"fixture","8.8",List.of("gbasedbt"),Map.of("gbasedbt",List.of("events")));
        var context=new CaptureProvider.Context(settings,"test",10,"fixture");
        var provider=new SqlISnapshotProvider();
        var queue=new java.util.concurrent.LinkedBlockingQueue<SourceTransaction>();
        SourcePosition durable;
        try(var src=provider.openCapture("GBASE8S_CDC_V66",context);var db=connect(port,"fixture");var st=db.createStatement()){
            SourcePosition start;
            try(var snap=src.snapshot(src.discover().getFirst())){
                if(!snap.next(10).isEmpty())throw new AssertionError();
                start=snap.baseline();
            }
            try(var tail=src.stream(start,queue::add)){
                st.executeUpdate("insert into events values(99,'live')");
                var insert=queue.poll(30,java.util.concurrent.TimeUnit.SECONDS);
                tail.check();
                if(insert==null || insert.changes.getFirst().operation!=Change.Operation.INSERT)throw new AssertionError();
                durable=insert.position;
            }
            if(st.executeUpdate("delete from events where id=99")!=1 || !db.getAutoCommit())throw new AssertionError("delete did not commit");
            if(!queue.isEmpty())throw new AssertionError("unexpected extra event "+queue.peek().changes.getFirst().operation);
        }
        try(var src=provider.openCapture("GBASE8S_CDC_V66",context);var tail=src.stream(durable,queue::add)){
            // The idle log tail can be delayed until the next source commit.
            // It must never overtake the transaction committed while the reader was offline.
            try(var writer=connect(port,"fixture");var stmt=writer.createStatement()){
                stmt.executeUpdate("insert into events values(100,'next')");
            }
            var delete=queue.poll(30,java.util.concurrent.TimeUnit.SECONDS);
            tail.check();
            if(delete==null || delete.changes.getFirst().operation!=Change.Operation.DELETE)throw new AssertionError(delete==null?"delete missing":"got "+delete.changes.getFirst().operation);
        }
        System.out.println("PASS GBase native source snapshot, live insert and offline delete recovery");
    }
}
