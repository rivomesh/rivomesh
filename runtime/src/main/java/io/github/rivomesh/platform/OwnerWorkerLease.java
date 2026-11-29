package io.github.rivomesh.platform;

import java.util.IdentityHashMap;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.function.Supplier;

/** A local start fence for managed journal workers under one shared control lease. */
final class OwnerWorkerLease {
    private final Supplier<ControlStore.Lease> leases;
    private final Map<TaskWorker,Boolean> workers=new IdentityHashMap<>();
    private ControlStore.Lease admitted;
    private String executionHold;

    OwnerWorkerLease(Supplier<ControlStore.Lease> leases){
        this.leases=leases;
    }

    private static boolean same(ControlStore.Lease a,ControlStore.Lease b){
        return a!=null&&b!=null&&a.epoch==b.epoch&&a.nodeId.equals(b.nodeId)&&a.incarnation.equals(b.incarnation);
    }

    private ControlStore.Lease live(){
        try{return leases.get();}
        catch(ControlStore.Fenced unavailable){return null;}
    }

    synchronized boolean admitted(ControlStore.Lease lease){
        return same(admitted,lease);
    }

    synchronized boolean permitsStart(){
        return same(admitted,live());
    }

    synchronized boolean permitsStart(ControlStore.Lease lease) {
        return same(admitted, lease) && permitsStart();
    }

    synchronized boolean permitsExecution(){
        return executionHold==null&&permitsStart()
                &&workers.entrySet().stream().noneMatch(entry->entry.getValue()&&entry.getKey().alive());
    }

    synchronized String executionHold(){return executionHold;}

    synchronized void executionHold(String hold){
        executionHold=hold;
        if(hold!=null)fenceWorkers();
    }

    @FunctionalInterface interface PreparedStart<T>{TaskWorker start(T prepared)throws Exception;}

    <T> TaskWorker prepareAndLaunch(Callable<T> prepare,PreparedStart<T> start)throws Exception{
        ControlStore.Lease generation=launchGeneration();
        if(generation==null)return null;
        // Remote admission can stall. The monitor must still fence already running workers.
        T prepared=prepare.call();
        return launch(generation,()->start.start(prepared));
    }

    synchronized ControlStore.Lease launchGeneration(){
        return permitsExecution()?admitted:null;
    }

    synchronized TaskWorker launch(Callable<TaskWorker> start)throws Exception{
        return launch(admitted,start);
    }

    private synchronized TaskWorker launch(ControlStore.Lease expected,Callable<TaskWorker> start)throws Exception{
        if(!same(admitted,expected)||!permitsExecution())return null;
        TaskWorker worker=start.call();
        workers.put(worker,false);
        monitor();
        return worker;
    }

    synchronized void monitor(){
        if(admitted!=null&&!permitsStart())suspend();
    }

    synchronized void suspend(){
        admitted=null;
        fenceWorkers();
    }

    private void fenceWorkers(){
        for(Map.Entry<TaskWorker,Boolean> entry:workers.entrySet()){
            if(!entry.getValue()&&entry.getKey().alive()){
                entry.getKey().fence();
                entry.setValue(true);
            }
        }
    }

    synchronized boolean quiescent(){
        return workers.keySet().stream().noneMatch(TaskWorker::alive);
    }

    synchronized boolean admit(ControlStore.Lease checked){
        if(!quiescent()||!same(checked,live()))return false;
        admitted=checked;
        return true;
    }

    synchronized boolean retired(TaskWorker worker){
        return Boolean.TRUE.equals(workers.remove(worker));
    }
}
