import io.github.rivomesh.api.NativeSnapshotProvider.SourceSettings;
import io.github.rivomesh.cdc.*;
import java.util.*;
import java.util.concurrent.*;

class HBaseWalRead {
    public static void main(String[] args)throws Exception{
        var provider=new io.github.rivomesh.hbase.HBaseSnapshotProvider();
        var settings=new SourceSettings(NativeSnapshots.login(args[0],"",""),"test",null,List.of("default"),Map.of("default",List.of("orders")));
        var context=new io.github.rivomesh.api.CaptureProvider.Context(settings,"journal",100);
        try(var wrong=provider.openCapture("APPEND_FEED",context)){
            throw new AssertionError("Accepted wrong HBase capture mode");
        }catch(IllegalStateException expected){
            if(!"CAPTURE_ROUTE_CHANGED".equals(expected.getMessage()))throw expected;
        }
        try(var source=provider.openCapture("WAL_REPLICATION",context)){
            ((JournalBoundSource)source).bindGeneration("journal-task");
            var table=source.discover().getFirst();
            try(var snapshot=source.snapshot(table)){
                var page=snapshot.next(10);
                if(page.size()!=1 || !snapshot.next(10).isEmpty())throw new AssertionError();
                var start=snapshot.baseline();
                var binding=(io.github.rivomesh.api.ReplicationProfile.BoundCapture)source;
                if(!"WAL_REPLICATION".equals(binding.captureRouteId()))throw new AssertionError("Wrong route");
                binding.validateCheckpoint(start);
                var wrong=new java.util.HashMap<>(start.getPayload());
                wrong.put("mode","ordered-feed-v1");
                try{
                    binding.validateCheckpoint(new io.github.rivomesh.api.SourcePosition(1,source.type(),"test",wrong));
                    throw new AssertionError("Accepted a different capture route");
                }catch(IllegalStateException expected){
                    if(!"CAPTURE_ROUTE_CHANGED".equals(expected.getMessage()))throw expected;
                }

                if(!"0".equals(start.getPayload().get("sequence")))throw new AssertionError("Unexpected baseline "+start.getPayload().get("sequence"));
                System.out.println("READY");
                if(System.in.read()!='1')throw new AssertionError();
                var queue=new LinkedBlockingQueue<SourceTransaction>();
                for(String op:List.of("INSERT","UPDATE","UPDATE","DELETE","DELETE")){
                    try(var stream=source.stream(start,queue::add)){
                        var tx=queue.poll(15,TimeUnit.SECONDS);
                        stream.check();
                        if(tx==null || !"journal-task".equals(tx.streamGeneration) || !op.equals(tx.changes.getFirst().operation.name()))throw new AssertionError(op);
                        if(op.equals("DELETE") && tx.position.getPayload().get("sequence").equals("5")
                                && !page.getFirst().equals(tx.changes.getFirst().before))throw new AssertionError("seed mismatch");
                        start=tx.position;
                    }
                    queue.clear();
                }
                source.validateFailover(start,List.of());
                System.out.println("PASS native WAL to HBase source, seeded row and resume");
            }
        }
    }
}
