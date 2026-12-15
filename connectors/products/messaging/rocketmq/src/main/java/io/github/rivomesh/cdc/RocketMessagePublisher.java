package io.github.rivomesh.cdc;

import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.transport.rocketmq.RocketTransport;
import java.util.*;

/** Java-only boundary between the fan-out engine and the native RocketMQ SDK. */
public final class RocketMessagePublisher implements ConfirmedPublisher {
    private final int queues;
    private final boolean routeByKey;
    private final boolean autoCreate;private final RocketTransport transport;
    public RocketMessagePublisher(RocketTransport.Settings settings, boolean autoCreate, String binding, boolean routeByKey)throws Exception{
        this.routeByKey = routeByKey;
        this.queues=settings.queues;this.autoCreate=autoCreate;try{transport=new RocketTransport(settings,binding);}catch(Exception failure){throw translated(failure);}}

    private static Exception translated(Exception failure){if(failure instanceof RocketTransport.Failure){RocketTransport.Failure error=(RocketTransport.Failure)failure;return new SyncFailure(error.code,"MESSAGE_PUBLICATION",error.retryable,"RocketMQ operation was not confirmed",failure,null,0,null);}return failure;}
    public static void check(RocketTransport.Settings settings)throws Exception{try{RocketTransport.check(settings);}catch(Exception failure){throw translated(failure);}}
    @Override public boolean requiresProgress(){return true;}
    @Override public void resumeProgress(String progress)throws Exception{try{transport.resumeProgress(progress);}catch(Exception failure){throw translated(failure);}}
    @Override public String confirmedProgress(){return transport.confirmedProgress();}
    @Override public String identity(){return transport.identity();}
    void verifyPrecedingCommit(String progress,String expectedIdentityHash,String expectedEventId)throws Exception{
        try{
            String identity=transport.verifyPrecedingCommit(progress,expectedEventId);
            if(!expectedIdentityHash.equals(Codec.sha256(identity)))throw new IllegalStateException("ROCKETMQ_RESOURCE_ID_CHANGED");
        }catch(Exception failure){
            throw translated(failure);
        }
    }
    @Override public void verifyRetained(String progress,String identityHash,String event,String kind)throws Exception{
        verifyPrecedingCommit(progress,identityHash,event);
    }
    @Override public void prepare(Set<String> destinations)throws Exception{try{transport.prepare(autoCreate);}catch(Exception failure){throw translated(failure);}}
    @Override public boolean requiresIntroducedProgress(){return true;}
    @Override public boolean supportsOfflineStart(){return queues == 1;}
    @Override public void prepareNewAtRetainedCut()throws Exception{try{transport.prepareOfflineStart();}catch(Exception failure){throw translated(failure);}}
    @Override public void require(Set<String> destinations)throws Exception{try{transport.prepare(false);}catch(Exception failure){throw translated(failure);}}
    @Override public void publish(List<Message> messages)throws Exception{
        var batch = new ArrayList<RocketTransport.Publication>();
        for (Message message : messages) {
            int lane = queues == 1 ? 0 : MessageEvent.publicationPartition(message.body, queues, routeByKey);
            for (int index = 0; index < queues; index++) {
                if (lane >= 0 && lane != index) continue;
                var publication = new RocketTransport.Publication();
                publication.partition = index;
                publication.id = message.id;
                publication.channel = message.destination;
                publication.key = message.key;
                publication.body = message.body;
                publication.headers.putAll(message.headers);
                batch.add(publication);
            }
        }
        try { transport.publish(batch); }
        catch (Exception failure) { throw translated(failure); }
    }
    @Override public void close(){transport.close();}
}
