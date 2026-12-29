import io.github.rivomesh.api.NativeSnapshotProvider.SourceSettings;
import io.github.rivomesh.api.*;
import io.github.rivomesh.cdc.*;
import io.github.rivomesh.hbase.HBaseSnapshotProvider;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;

class HBaseHandoff {
    public static void main(String[] args) throws Exception {
        String route=args[1];
        boolean wal=route.equals("WAL_REPLICATION");
        String name=wal?"orders":"events";
        Path file=Path.of(args[2]);
        var settings=new SourceSettings(NativeSnapshots.login(args[0],"",""),"test",null,
                List.of("default"),Map.of("default",List.of(name)));
        var context=new CaptureProvider.Context(settings,"journal",100);
        try(var source=new HBaseSnapshotProvider().openCapture(route,context)){
            ((JournalBoundSource)source).bindGeneration("handoff");
            var binding=(ReplicationProfile.BoundCapture)source;
            if(!route.equals(binding.captureRouteId()))throw new AssertionError();
            var table=source.discover().getFirst();
            if(args[3].equals("seed")){
                try(var snapshot=source.snapshot(table)){
                    if(snapshot.next(10).size()!=1 || !snapshot.next(10).isEmpty())throw new AssertionError();
                    var start=snapshot.baseline();
                    if(!"0".equals(start.getPayload().get("sequence")))throw new AssertionError();
                    Files.writeString(file,Codec.encode(start),StandardOpenOption.CREATE_NEW);
                }
            }else{
                var start=Codec.JSON.readValue(Files.readString(file),SourcePosition.class);
                binding.validateCheckpoint(start);
                if(args[3].equals("conflict")){
                    try{
                        source.validateFailover(start,List.of());
                        throw new AssertionError("Conflicting cells accepted");
                    }catch(IllegalStateException e){
                        if(!"SOURCE_LOG_GAP".equals(e.getMessage()))throw e;
                    }
                    System.out.println("PASS "+route+" conflicting cells refused at "+start.getPayload().get("sequence"));
                    return;
                }
                int n=Integer.parseInt(args[3]);
                if(!(""+(n-1)).equals(start.getPayload().get("sequence")))throw new AssertionError();
                source.validateFailover(start,List.of());
                var events=new LinkedBlockingQueue<SourceTransaction>();
                try(var stream=source.stream(start,events::add)){
                    var tx=events.poll(20,TimeUnit.SECONDS);
                    stream.check();
                    var expected=wal?List.of("INSERT","UPDATE","UPDATE","DELETE","DELETE"):List.of("INSERT","UPDATE","DELETE");
                    if(tx==null || !"handoff".equals(tx.streamGeneration) || tx.changes.size()!=1
                            || !expected.get(n-1).equals(tx.changes.getFirst().operation.name())
                            || !source.includes(tx.position,tx.id) || !(""+n).equals(tx.position.getPayload().get("sequence")))
                        throw new AssertionError("unexpected transaction "+n);
                    binding.validateCheckpoint(tx.position);
                    Files.writeString(file,Codec.encode(tx.position));
                }
            }
            System.out.println("PASS "+route+" "+args[3]);
        }
    }
}
