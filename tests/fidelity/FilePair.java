package io.github.rivomesh;

import io.github.rivomesh.cdc.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;

public class FilePair {
    public static void main(String[] args) throws Exception {
        for(String kind:List.of("csv","parquet")){
            Path root=Path.of(args[0],kind);
            Files.createDirectories(root.resolve("inbox"));
            Files.createDirectories(root.resolve("outbox"));
            var file=root.resolve("inbox/items."+kind);
            var output=root.resolve("outbox/copy__items."+kind);
            boolean csv=kind.equals("csv");
            if(csv) Files.writeString(file,"\ufeffid,value\r\n001,\"x,\ny\"\r\n002,\\N\r\n003,\"\"\r\n");
            else try(var db=ParquetFiles.engine();var sql=db.createStatement()){
                sql.execute("COPY (SELECT 12.340::DECIMAL(20,3) AS amount, TIMESTAMP_NS '2026-01-01 00:00:00.123456789' AS ts, " +
                    "v FROM (VALUES ([[1],[2]]),([]),(NULL)) t(v)) TO "+ParquetFiles.literal(file)+" (FORMAT PARQUET)");
            }
            var c=new PipelineConfig();
            c.pipelineId="files"+kind;c.nodeId="test";c.source.clusterId=c.pipelineId;
            c.source.type=kind.toUpperCase(Locale.ROOT);c.source.topology="SINGLE";
            c.source.jdbc=new Config.JdbcSource();c.source.jdbc.url=kind+"://local/inbox";
            c.databases=List.of(kind);c.sourceTables.put(kind,List.of("items"));
            c.journal.path=root.resolve("log").toString();c.journal.namespace="file_log";
            var t=new PipelineConfig.Target();t.id="dest";t.setProductId(c.source.type);
            t.url=kind+"://local/outbox";t.mappings.put(kind,"copy");t.syncMode=PipelineConfig.SyncMode.SNAPSHOT_ONLY;
            c.targets.add(t);
            c.validate();
            PipelineEngine.check(c);
            var cut=new AtomicBoolean();
            String table=TableSchema.identity(c.pipelineId,kind,"items");
            try(var engine=new PipelineEngine(c,(journal,lease)->{
                var state=journal.snapshot("source",table);
                if(state!=null&&"COMPLETE".equals(state.state)){cut.set(true);throw new InterruptedException("cut");}
            })){engine.run();} catch(InterruptedException expected){}
            if(!cut.get()||Files.exists(output))throw new AssertionError("partial publication");
            PairCuts.exercise(c);
            for(int i=0;i<2;i++)try(var engine=new PipelineEngine(c)){engine.run();}
            if(!csv){
                if(Files.mismatch(file,output)!=-1)throw new AssertionError("parquet bytes");
                try(var db=ParquetFiles.engine();var q=db.createStatement();var rows=q.executeQuery(
                        "SELECT amount,epoch_ns(ts),len(v) FROM read_parquet("+ParquetFiles.literal(output)+")")){
                    for(String n:new String[]{"2","0",null}){
                        if(!rows.next()||!"12.340".equals(rows.getString(1))||rows.getLong(2)%1000000000!=123456789
                                ||!Objects.equals(n,rows.getString(3))) throw new AssertionError("typed row");
                    }
                }
            }else {
                if(!Files.readString(output).startsWith("\ufeff"))throw new AssertionError("BOM");
                Files.writeString(file,"id,value\n01,x,y\n");
                try{ PipelineEngine.check(c); throw new AssertionError("extra field"); }
                catch(IllegalArgumentException|IllegalStateException expected){}
            }
            System.out.println("PASS "+kind+" "+c.fingerprint());
        }
    }
}
