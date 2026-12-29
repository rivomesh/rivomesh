package io.github.rivomesh.platform;

import java.time.Clock;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

public final class ReadPressureProbe {
    static WorkspaceTablePages.Owner owner(String tenant,String id) {
        return new WorkspaceTablePages.Owner("session","auth",tenant,"actor",id,"revision","profile","db","public","orders");
    }
    static void reject(Runnable op,String reason) {
        try { op.run(); throw new AssertionError("accepted "+reason); }
        catch (TaskService.Conflict failure) { if(!reason.equals(failure.getMessage()))throw failure; }
    }
    public static void main(String[] args) throws Exception {
        if (!ReadPressureProbe.class.desiredAssertionStatus())throw new AssertionError("enable assertions");
        var guard=new TenantInFlight();
        var quota=new TenantInFlight();
        var worker=guard.query("a","orders",quota.reserve("a",TenantDirectory.Quota.CONCURRENT_QUERIES,4L)).transfer();
        try (var second=guard.query("a","orders",null);
             var third=guard.query("a","events",null);
             var fourth=guard.query("a","transactions",null);
             var isolated=guard.query("b","orders",null)) {
            assert quota.busy("a") && guard.queryCount("a")==4 && guard.queryCount("b")==1;
            reject(()->guard.query("a","unused",null),"SQL_WORKSPACE_BUSY");
            var rejected=new AtomicInteger();
            try(var pool=Executors.newVirtualThreadPerTaskExecutor()){
                for(int i=0;i<500;i++)pool.submit(()->{
                    reject(()->guard.query("a","orders",quota.reserve("a",null,null)),"SQL_WORKSPACE_BUSY");
                    rejected.incrementAndGet();
                });
            }
            assert rejected.get()==500;
        }
        assert guard.queryCount("a")==1 && quota.busy("a");
        worker.close();
        worker.close();
        assert guard.queryCount("a")==0 && guard.queryCount("b")==0 && !quota.busy("a");
        var pages=new WorkspaceTablePages(Clock.systemUTC());
        var result=new ConnectionQuery.Result(UUID.randomUUID(),"version","local",Instant.now(),
                List.of(new ConnectionQuery.OutputColumn("id",false)),Collections.nCopies(100,List.of("123")),false);
        var a=owner("a","orders");
        var b=owner("b","orders");
        var retained=pages.first(b,result).token();
        var evicted=pages.first(a,result).token();
        for(int i=0;i<8;i++)pages.first(a,result);
        reject(()->pages.read(a,evicted,50),"CONNECTION_QUERY_PAGE_EXPIRED");
        reject(()->pages.read(a,retained,50),"CONNECTION_QUERY_PAGE_EXPIRED");
        assert pages.read(b,retained,50).result().rows().size()==50;
        System.out.println("PASS tenant and connection isolation, 500 rejections, worker transfer, page eviction");
    }
}
