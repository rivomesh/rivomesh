import io.github.rivomesh.cdc.*;
import io.github.rivomesh.api.SourcePosition;
import java.util.*;
import java.nio.file.*;

/** Test the shared receiver after decoding. Coordinates are synthetic, never vendor positions. */
class JournalTakeover {
    static void check(boolean ok){if(!ok)throw new AssertionError();}
    static List<Cell> image(String key,String value){return List.of(Cell.value(key),Cell.value(value));}
    static class LostReply extends Exception {}
    static void run(Path root,String product,String route)throws Exception {
        String id=product+"/"+route;
        var table=new TableSchema();
        table.database="sample";table.name="orders";
        table.id=TableSchema.identity(product,route,table.name);
        table.columns.add(TableSchema.Column.messageField("id",TableSchema.Type.STRING,false));
        table.columns.add(TableSchema.Column.messageField("note",TableSchema.Type.STRING,false));
        table.primaryKey.add("id");
        var config=new JdbcJournal.Settings();
        config.driver="org.h2.Driver";
        config.url="jdbc:h2:file:"+root.resolve(Codec.sha256(id))+";WRITE_DELAY=0";
        config.pipelineId="pipeline";
        var insert=new LogDelivery.Row(Change.Operation.INSERT,null,image("2","B"));
        var update=new LogDelivery.Row(Change.Operation.UPDATE,image("1","A"),image("1","C"));
        var delete=new LogDelivery.Row(Change.Operation.DELETE,image("2","B"),null);
        try(var a=new JdbcJournal(config)){
            a.initialize(Codec.sha256(id),"g1",List.of("target"));
            var lease=a.claim("primary",30000);
            var writer=new LogDelivery(product,"cluster",route,"g1",table,tx->{
                long sequence=a.append(lease,tx);
                if(sequence==2) throw new LostReply();
            });
            var baseline=writer.position("10","10");
            writer.resume(baseline);
            a.baseline(lease,baseline);
            a.saveSchema(lease,table);
            writer.publish("11","11",List.of(insert));
            var cut=writer.checkpoint();
            try{writer.publish("12","12",List.of(update));throw new AssertionError();}
            catch(LostReply expected){check(writer.checkpoint().equals(cut));}
            a.release(lease);
            try(var b=new JdbcJournal(config)){
                b.initialize(Codec.sha256(id),"g1",List.of("target"));
                var replacement=b.claim("standby",30000);
                check(b.captured().equals(writer.position("12","12")));
                var stale=new LogDelivery(product,"cluster",route,"g1",table,tx->a.append(lease,tx));
                stale.resume(b.captured());
                try{stale.publish("13","13",List.of(delete));throw new AssertionError();}
                catch(JdbcJournal.Fenced expected){check(b.captured().equals(stale.checkpoint()));}
                for(String changed:List.of(route+"-other",route)){
                    var invalid=new LogDelivery(product,"cluster",changed,changed.equals(route)?"g2":"g1",table,tx->{throw new AssertionError();});
                    try{invalid.resume(cut);throw new AssertionError();}
                    catch(IllegalStateException expected){check("LOG_IDENTITY_OR_RETENTION_GAP".equals(expected.getMessage()));}
                }
                var reader=new LogDelivery(product,"cluster",route,"g1",table,tx->b.append(replacement,tx));
                reader.resume(cut);
                reader.publish("12","12",List.of(update));
                reader.publish("13","13",List.of(delete));
                check(b.captured().equals(reader.checkpoint()));
                b.release(replacement);
            }
        }
        try(var recovered=new JdbcJournal(config)){
            recovered.initialize(Codec.sha256(id),"g1",List.of("target"));
            var sink=new TreeMap<>(Map.of("1","A"));
            var rows=recovered.read("target",10);
            check(rows.size()==3);
            for(int i=0;i<3;i++){
                var tx=rows.get(i);
                check(tx.sequence==i+1 && tx.transaction.position.getPayload().get("commit").equals(""+(11+i)));
                OutboxTakeover.apply(sink,tx.transaction);
            }
            check(sink.equals(Map.of("1","C")));
        }
        System.out.println("PASS normalized journal takeover "+id);
    }
    public static void main(String[] args)throws Exception{
        for(String row:Files.readAllLines(Path.of(args[1]))){
            String[] fields=row.split("/");
            run(Path.of(args[0]),fields[0],fields[1]);
        }
    }
}
