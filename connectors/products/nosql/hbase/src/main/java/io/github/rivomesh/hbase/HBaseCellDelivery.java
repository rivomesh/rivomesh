package io.github.rivomesh.hbase;

import io.github.rivomesh.cdc.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.TimeUnit;

/** Native single-region delivery. Only an operator-installed SDK launcher can select a destination. */
final class HBaseCellDelivery {
    static boolean nativeTable(TableSchema t){return "HBASE".equals(t.sourceEngine);}
    static String region(HBaseRest rest,String name)throws Exception{
        var entries=rest.get("/"+name+"/regions",262144).path("Region");
        if(entries.size()!=1)throw invalid();
        var entry=entries.path(0);
        String full=entry.path("name").asText("");
        if(!full.startsWith(name+",,") || !full.matches("[a-zA-Z0-9_.:-]+,,[0-9]+[.][0-9a-f]{32}[.]"))throw invalid();
        return full.substring(full.length()-33,full.length()-1);
    }
    static IllegalStateException invalid(){return new IllegalStateException("HBASE_NATIVE_CELL_BINDING_INVALID");}
    static String region(TableSchema t){
        if(t.columns.size()!=2 || !t.primaryKey.equals(List.of("row_key"))
                || !t.columns.getLast().name.matches("cells_[0-9a-f]{32}"))throw invalid();
        return t.columns.getLast().name.substring(6);
    }

    static void send(HBaseRest rest,TableSchema t,String target,List<List<Cell>> rows)throws Exception{
        String from=HBaseRest.tablePath(t.database,t.name);
        if(from.equals(target))throw invalid();
        String configured=System.getProperty("rivomesh.hbase.cellWriter","");
        Path launcher=Path.of(configured);
        if(!launcher.isAbsolute() || !Files.isRegularFile(launcher) || !Files.isExecutable(launcher))
            throw new IllegalStateException("HBASE_NATIVE_CELL_WRITER_REQUIRED");
        var batch=new ArrayList<Object>();
        for(var row:rows){
            if(row.size()!=2 || row.stream().anyMatch(c->!c.present || c.value==null))throw invalid();
            batch.add(Map.of("key",row.getFirst().value,"cells",Codec.JSON.readTree(row.getLast().value)));
        }
        byte[] request=Codec.JSON.writeValueAsBytes(Map.of("source",from,"target",target,
                "sourceRegion",region(t),"targetRegion",region(rest,target),"batch",batch));
        var process=new ProcessBuilder(launcher.toString()).redirectError(ProcessBuilder.Redirect.DISCARD).start();
        var timer=java.util.concurrent.CompletableFuture.delayedExecutor(60,TimeUnit.SECONDS);
        Runnable terminate=()->{
            process.descendants().forEach(ProcessHandle::destroyForcibly);
            if(process.isAlive())process.destroyForcibly();
        };
        timer.execute(()->{if(process.isAlive())terminate.run();});
        try{
            try(var stream=process.getOutputStream()){stream.write(request);}
            if(!process.waitFor(60,TimeUnit.SECONDS) || process.exitValue()!=0
                    || !new String(process.getInputStream().readNBytes(64),java.nio.charset.StandardCharsets.US_ASCII)
                            .trim().equals("NATIVE_CELLS_OK "+rows.size()))throw invalid();
        }finally{if(process.isAlive())terminate.run();}
    }
}
