package io.github.rivomesh.platform;

import java.util.*;

/** Shared metadata authority. Node observations do not grant Worker execution ownership. */
interface ControlStore extends AutoCloseable {
    final class Unavailable extends IllegalStateException {
        Unavailable(){super("CONTROL_STORE_UNAVAILABLE");}
        Unavailable(Throwable failure){super("CONTROL_STORE_UNAVAILABLE", failure);}
    }
    final class Fenced extends IllegalStateException { Fenced(){super("NODE_REGISTRATION_FENCED");} }
    final class Expired extends IllegalStateException { Expired(){super("NODE_REGISTRATION_EXPIRED");} }
    final class Node {
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String role;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String ownerDirectoryId;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String executionHold;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public Boolean executionQuiescent;
        public String id, incarnation, version, artifactSha256, jvm, architecture, advertiseUrl;
        public int processors, taskCapacity, runningCapacity;
        public long heapBytes;
        String roleName(){return role==null?"CONTROLLER_WORKER":role;}
        boolean executes(){return Arrays.asList("CONTROLLER_WORKER","AGENT").contains(roleName());}
    }
    final class Task {
        public String id, revision, desired, workerState, observedAt;
    }
    final class Lease {
        final String nodeId,incarnation; final long epoch;
        Lease(String nodeId,String incarnation,long epoch){this.nodeId=nodeId;this.incarnation=incarnation;this.epoch=epoch;}
    }
    static void validateObservations(ClusterConfig config, Node node, List<Task> tasks){
        if(node==null||!Objects.equals(node.id,config.nodeId)||node.incarnation==null||!node.incarnation.matches("[a-f0-9-]{36}")||tasks==null||tasks.size()>200)throw new IllegalArgumentException("NODE_OBSERVATION_INVALID");
        if(!Objects.equals(node.role,config.observationRole())||!config.executes()&&(!tasks.isEmpty()||node.taskCapacity!=0||node.runningCapacity!=0))throw new IllegalArgumentException("NODE_ROLE_INVALID");
        if(node.ownerDirectoryId!=null&&!node.ownerDirectoryId.matches("[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}"))throw new IllegalArgumentException("NODE_DIRECTORY_INVALID");
        Set<String> ids=new HashSet<>();for(Task task:tasks)if(task==null||task.id==null||!task.id.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")||!ids.add(task.id))throw new IllegalArgumentException("NODE_OBSERVATION_INVALID");
    }
    Lease register(Node node,List<Task> tasks)throws Exception;
    void heartbeat(Lease lease,Node node,List<Task> tasks)throws Exception;
    void stopped(Lease lease)throws Exception;
    Map<String,Object> page(String after,int limit)throws Exception;
    void close();
}
