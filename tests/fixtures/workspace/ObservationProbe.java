package io.github.rivomesh.platform;

import io.github.rivomesh.api.WorkspaceObservation;
import io.github.rivomesh.api.WorkspaceObservation.*;
import io.github.rivomesh.Model;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

public final class ObservationProbe {
    static final Instant T=Instant.parse("2026-01-01T00:00:00Z");
    static final Window WINDOW=new Window(T,T.plusSeconds(60),ZoneOffset.UTC,Duration.ofSeconds(1));
    static final Budget LIMIT=new Budget(5,4096,2,4,1,2000);
    static Scope scope(String tenant,String node) {
        return new Scope(tenant,"reader","fixture","v1","p1",node,"public","default");
    }
    static final Scope SCOPE=scope("a","node1");
    interface Checked { void run() throws Exception; }
    static void rejects(Class<?> type, Checked operation) throws Exception {
        try { operation.run(); throw new AssertionError("expected "+type); }
        catch(Exception failure) { if (!type.isInstance(failure)) throw failure; }
    }
    static class Fixture implements WorkspaceObservation {
        final Shape shape;
        final AtomicBoolean allowed=new AtomicBoolean(true);
        final AtomicInteger closed=new AtomicInteger();
        final CountDownLatch entered=new CountDownLatch(1), release=new CountDownLatch(1);
        boolean block, revoke, overflow;
        int cancels;
        Fixture(Shape shape){this.shape=shape;}
        public Descriptor descriptor(){
            return new Descriptor("fixture","observe.read",1,View.STREAM,Set.of(Action.QUERY),5);
        }
        public Operation operation(){return new Operation(shape,LIMIT,true,false,true,1000);}
        public Outcome cancel(String ref){cancels++;return Outcome.CONFIRMED;}
        public Reader open(Scope scope,Window window) {
            if (!SCOPE.equals(scope)) throw new SecurityException();
            return new Reader(){
                public void close(){closed.incrementAndGet();release.countDown();}
                public Batch pull(String cursor,Budget budget) throws Exception {
                    entered.countDown();
                    if(block && !release.await(3,TimeUnit.SECONDS))throw new TimeoutException();
                    if(revoke)allowed.set(false);
                    if(cursor!=null && !"page2".equals(cursor))throw new SecurityException();
                    var rows=new ArrayList<Sample>();
                    var source=Map.of("public","visible","credential","NEVER_EXPOSE",
                            "log","event=login token=NEVER_EXPOSE");
                    for(int i : cursor==null?new int[]{5,60,1}:new int[]{1,7}){
                        if(!window.contains(T.plusSeconds(i)))continue;
                        String value=switch(shape) {
                            case SERIES -> Integer.toString(i*10);
                            case PAGE -> "page="+(cursor==null?1:2);
                            case RECORD -> source.get("public")+" version=1";
                            case POINT -> "sensor-"+i;
                            case EVENTS -> source.get("log").replaceAll("token=[^ ]+","token=***");
                        };
                        rows.add(new Sample("id"+i,"line",overflow?"x".repeat(5000):value,
                                shape==Shape.SERIES?"ms":"count","fixture",T.plusSeconds(i),
                                shape==Shape.POINT?Quality.BAD:Quality.GOOD,Map.of("resource",scope.resource())));
                    }
                    return new Batch(rows,cursor==null?"page2":null,false,cursor==null?0:1,shape==Shape.PAGE?5000:0);
                }
            };
        }
        ObservationLease lease(Scope scope,ObservationLease.Resume resume,int ttl) throws Exception {
            var registry=WorkspaceExtensions.index(List.of(this));
            if(!registry.errors().isEmpty())throw new AssertionError(registry.errors());
            var read=Set.of(Action.QUERY);
            return registry.observe("fixture",()->new WorkspaceExtensions.Scope(read,read,read,read,
                    allowed.get()?read:Set.of(),read,read),scope,WINDOW,LIMIT,resume,ttl);
        }
    }
    // External receipts survive executor replacement. A lost reply must not trigger a second device command.
    static class Service {
        int revision=1,calls;
        final Map<String,Outcome> receipts=new ConcurrentHashMap<>();
        synchronized Outcome submit(String id,int expected,boolean lost) {
            if(receipts.containsKey(id))return receipts.get(id);
            if(expected!=revision)return Outcome.CONFLICT;
            calls++;revision++;
            receipts.put(id,lost?Outcome.UNKNOWN:Outcome.ACCEPTED);
            return receipts.get(id);
        }
    }
    public static void main(String[] args) throws Exception {
        if(!ObservationProbe.class.desiredAssertionStatus())throw new AssertionError("use -ea");
        for(var shape:Shape.values()){
            var provider=new Fixture(shape);
            ObservationLease.Resume resume;
            try(var first=provider.lease(SCOPE,null,10000)){
                var page=first.read();
                assert page.items().size()==2 && page.items().getLast().time().equals(T.plusSeconds(1));
                assert !Model.JSON.writeValueAsString(page).contains("NEVER_EXPOSE");
                if(shape==Shape.SERIES)assert page.items().getFirst().value().equals("50");
                if(shape==Shape.RECORD)assert page.items().getFirst().value().equals("visible version=1");
                if(shape==Shape.EVENTS)assert page.items().getFirst().value().equals("event=login token=***");
                if(shape==Shape.POINT)assert page.items().getFirst().quality()==Quality.BAD;
                if(shape==Shape.PAGE)assert page.retryMillis()==5000;
                rejects(RejectedExecutionException.class,first::read);
                resume=first.checkpoint();
            }
            assert provider.closed.get()==1 && provider.cancels==0;
            rejects(SecurityException.class,()->provider.lease(scope("other","node1"),resume,10000));
            rejects(SecurityException.class,()->provider.lease(scope("a","node2"),resume,10000));
            try(var second=provider.lease(SCOPE,resume,10000)){
                var page=second.read();
                if(shape==Shape.PAGE)assert page.items().getFirst().value().equals("page=2");
                assert page.gap() && page.dropped()==1 && page.items().size()==1 && page.items().getFirst().id().equals("id7");
            }
            provider.overflow=true;
            try(var large=provider.lease(SCOPE,null,10000)){rejects(IllegalArgumentException.class,large::read);}
            provider.overflow=false;
            provider.revoke=true;
            try(var revoked=provider.lease(SCOPE,null,10000)){rejects(SecurityException.class,revoked::read);}
            assert provider.closed.get()==4;
            var slow=new Fixture(shape);
            slow.block=true;
            try(var lease=slow.lease(SCOPE,null,400);var executor=Executors.newVirtualThreadPerTaskExecutor()){
                var future=executor.submit(lease::read);
                assert slow.entered.await(1,TimeUnit.SECONDS);
                rejects(RejectedExecutionException.class,lease::read);
                rejects(ExecutionException.class,()->future.get(2,TimeUnit.SECONDS));
                assert slow.closed.get()==1 && slow.cancels==0;
            }
            assert slow.cancel("approved")==Outcome.CONFIRMED && slow.cancels==1;
            if(shape==Shape.RECORD||shape==Shape.POINT){
                var service=new Service();
                assert service.submit("approved",1,false)==Outcome.ACCEPTED;
                assert service.submit("stale",1,false)==Outcome.CONFLICT;
                service.receipts.replace("approved",Outcome.ACCEPTED,Outcome.CONFIRMED);
                assert service.submit("approved",1,false)==Outcome.CONFIRMED;
                assert service.submit("timeout",2,true)==Outcome.UNKNOWN;
                assert service.submit("timeout",3,false)==Outcome.UNKNOWN && service.calls==2;
            }
            System.out.println(shape+" PASS");
        }
    }
}
