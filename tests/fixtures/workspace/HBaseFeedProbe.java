import io.github.rivomesh.api.NativeSnapshotProvider.SourceSettings;
import io.github.rivomesh.cdc.*;
import java.util.*;
import java.util.concurrent.*;

class HBaseFeedProbe {
    public static void main(String[] args)throws Exception{
        var provider=new io.github.rivomesh.hbase.HBaseSnapshotProvider();
        var settings=new SourceSettings(NativeSnapshots.login(args[0],"",""),"test",null,List.of("default"),Map.of("default",List.of("events")));
        System.out.println("HBase fixture "+provider.probe(settings.login()));
        var context=new io.github.rivomesh.api.CaptureProvider.Context(settings,"journal",100);
        try(var wrong=provider.openCapture("WAL_REPLICATION",context)){
            throw new AssertionError("Accepted wrong HBase capture mode");
        }catch(IllegalStateException expected){
            if(!"CAPTURE_ROUTE_CHANGED".equals(expected.getMessage()))throw expected;
        }
        try(var source=provider.openCapture("APPEND_FEED",context)){
            ((JournalBoundSource)source).bindGeneration("journal-task");
            var table=source.discover().getFirst();
            try(var snapshot=source.snapshot(table)){
                if(snapshot.next(10).size()!=1 || !snapshot.next(10).isEmpty())throw new AssertionError();
            }
            var start=source.position();
                var binding=(io.github.rivomesh.api.ReplicationProfile.BoundCapture)source;
                if(!"APPEND_FEED".equals(binding.captureRouteId()))throw new AssertionError("Wrong route");
                binding.validateCheckpoint(start);
                var wrong=new java.util.HashMap<>(start.getPayload());
                wrong.put("mode","wal-feed-v1");
                try{
                    binding.validateCheckpoint(new io.github.rivomesh.api.SourcePosition(1,source.type(),"test",wrong));
                    throw new AssertionError("Accepted a different capture route");
                }catch(IllegalStateException expected){
                    if(!"CAPTURE_ROUTE_CHANGED".equals(expected.getMessage()))throw expected;
                }

            if(!"0".equals(start.getPayload().get("sequence")))throw new AssertionError();
            java.nio.file.Files.createFile(java.nio.file.Path.of(args[1]));
            if(System.in.read()!='1')throw new AssertionError();
            var events=new LinkedBlockingQueue<SourceTransaction>();
            for(var op:List.of(Change.Operation.INSERT,Change.Operation.UPDATE,Change.Operation.DELETE)){
                try(var stream=source.stream(start,events::add)){
                    var tx=events.poll(6,TimeUnit.SECONDS);
                    stream.check();
                    if(tx==null || !"journal-task".equals(tx.streamGeneration) || tx.changes.getFirst().operation!=op || !source.includes(tx.position,tx.id))throw new AssertionError();
                    start=tx.position;
                }
                events.clear();
            }
            try{source.validateFailover(start,List.of());throw new AssertionError();}
            catch(IllegalStateException gap){if(!"SOURCE_LOG_GAP".equals(gap.getMessage()))throw gap;}
            System.out.println("PASS HBase change feed insert/update/delete, restart, missing event refusal");
        }
    }
}
