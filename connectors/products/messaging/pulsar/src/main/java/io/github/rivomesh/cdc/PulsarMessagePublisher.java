package io.github.rivomesh.cdc;

import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.transport.pulsar.PulsarTransport;
import java.util.*;

/** Synchronous persistent-topic confirmations through the isolated Pulsar SDK. */
public final class PulsarMessagePublisher implements ConfirmedPublisher {
    private final boolean autoCreate;
    private final boolean dedicatedTopic;
    private final int partitions;
    private final boolean routeByKey;
    private final PulsarTransport transport;
    public PulsarMessagePublisher(PulsarTransport.Settings settings, boolean autoCreate, String binding, boolean routeByKey)throws Exception{
        this.routeByKey = routeByKey;
        this.autoCreate=autoCreate;this.dedicatedTopic=settings.dedicatedTopic;this.partitions=settings.partitions;try{transport=new PulsarTransport(settings,binding);}catch(Exception failure){throw translated(failure);}
    }

    private static Exception translated(Exception failure){if(failure instanceof PulsarTransport.Failure){PulsarTransport.Failure error=(PulsarTransport.Failure)failure;return new SyncFailure(error.code,"MESSAGE_PUBLICATION",error.retryable,"Pulsar operation was not confirmed",failure,null,0,null);}return failure;}
    public static void check(PulsarTransport.Settings settings)throws Exception{try{PulsarTransport.check(settings);}catch(Exception failure){throw translated(failure);}}
    @Override public void prepare(Set<String> destinations)throws Exception{try{transport.prepare(autoCreate);}catch(Exception failure){throw translated(failure);}}
    @Override public void require(Set<String> destinations)throws Exception{try{transport.prepare(false);}catch(Exception failure){throw translated(failure);}}
    @Override public boolean requiresIntroducedProgress(){return true;}
    @Override public boolean supportsOfflineStart(){return partitions == 0;}
    @Override public void prepareNewAtRetainedCut()throws Exception{try{transport.prepareOfflineStart();}catch(Exception failure){throw translated(failure);}}
    @Override public void publish(List<Message> messages)throws Exception{
        var batch = new ArrayList<PulsarTransport.Publication>(messages.size());
        for (Message message : messages) {
            var publication = new PulsarTransport.Publication();
            publication.id = message.id;
            publication.channel = message.destination;
            publication.key = message.key;
            publication.body = message.body;
            publication.headers.putAll(message.headers);
            if (partitions != 0) publication.partition = MessageEvent.publicationPartition(message.body, partitions, routeByKey);
            batch.add(publication);
        }
        try { transport.publish(batch); }
        catch (Exception failure) { throw translated(failure); }
    }
    @Override public String identity(){return transport.identity();}
    @Override public boolean requiresProgress(){return dedicatedTopic || partitions != 0;}
    @Override public String confirmedProgress(){return transport.confirmedProgress();}
    @Override public void resumeProgress(String progress)throws Exception{
        try{transport.resumeProgress(progress);}catch(Exception failure){throw translated(failure);}
    }
    void verifyPrecedingCommit(String progress,String identityHash,String event)throws Exception{
        verifyRetained(progress,identityHash,event,"COMMIT");
    }
    @Override public void verifyRetained(String progress,String identityHash,String event,String kind)throws Exception{
        try{
            if(!Codec.sha256(transport.verifyRetained(progress,event,kind)).equals(identityHash))
                throw new IllegalStateException("PULSAR_RECOVERY_PUBLICATION_UNCERTAIN");
        }catch(Exception failure){throw translated(failure);}
    }
    @Override public void close()throws Exception{try{transport.close();}catch(Exception failure){throw translated(failure);}}
}
