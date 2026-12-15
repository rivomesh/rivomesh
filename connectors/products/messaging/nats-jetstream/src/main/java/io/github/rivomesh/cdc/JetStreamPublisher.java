package io.github.rivomesh.cdc;

import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.ConnectorProvider;
import io.nats.client.*;
import io.nats.client.api.*;
import io.nats.client.impl.Headers;
import io.nats.client.impl.NatsMessage;
import java.time.Duration;
import java.util.*;

/** Native JetStream receipts and stream identity for the existing V1 destination. */
public final class JetStreamPublisher implements ConfirmedPublisher {
    final io.nats.client.Connection connection;final io.nats.client.JetStream stream;final JetStreamManagement management;final ConnectorProvider.Settings settings;final String binding;
    private String identity,confirmed;
    JetStreamPublisher(ConnectorProvider.Settings settings,String binding)throws Exception{
        this.settings=settings;
        this.binding=binding;
        connection=connect(settings);
        try{JetStreamOptions js=JetStreamOptions.builder().requestTimeout(Duration.ofMillis(settings.requestTimeoutMillis())).build();stream=connection.jetStream(js);management=connection.jetStreamManagement(js);}
        catch(Exception e){connection.close();throw e;}
    }
    static io.nats.client.Connection connect(ConnectorProvider.Settings settings)throws Exception{
        List<String> servers=new ArrayList<>();
        servers.add(settings.endpoint());
        servers.addAll(settings.fallbackEndpoints());
        // Keep the configured list authoritative, including during a failed TLS handshake.
        Options.Builder options=new Options.Builder().servers(servers.toArray(new String[0]))
                .ignoreDiscoveredServers().noRandomize()
                .connectionTimeout(Duration.ofMillis(settings.connectTimeoutMillis())).maxReconnects(0);
        var diagnostics = new VerifiedNatsTlsPort.Diagnostics();
        if(settings.endpoint().startsWith("tls:")){
            options.errorListener(diagnostics);
            // Resolve for the TCP dial without replacing the TLS peer name with its address.
            options.sslContext(io.github.rivomesh.api.BrokerCa.context(settings.options().get("tlsTrustCertsFilePath")));
            options.hostnameResolveMode(Options.HostnameResolveMode.HappyEyeballs)
                    .dataPortType(VerifiedNatsTlsPort.class.getName());
        }
        if(settings.token()!=null&&!settings.token().isEmpty())options.token(settings.token().toCharArray());
        else if(settings.username()!=null&&!settings.username().isEmpty())
            options.userInfo(settings.username(),settings.credential()==null?"":settings.credential());
        try { return Nats.connect(options.build()); }
        catch (java.io.IOException failure) {
            if (servers.size() == 1 && diagnostics.rejection != null) throw diagnostics.rejection;
            throw failure;
        }
    }

    private String streamName() { return settings.options().get("stream"); }
    private int replicas() { return Integer.parseInt(settings.options().get("replicas")); }

    public void prepare(Set<String> destinations)throws Exception{prepareStreamWithErrors(settings.autoCreate(),false);}
    public void require(Set<String> destinations)throws Exception{prepareStreamWithErrors(false,false);}
    @Override public boolean supportsOfflineStart() { return true; }
    @Override public void prepareNewAtRetainedCut() throws Exception {prepareStreamWithErrors(settings.autoCreate(),true);}
    private void prepareStreamWithErrors(boolean allowCreate, boolean emptyStart)throws Exception{
        if(identity!=null)return;
        try{prepareStream(allowCreate,emptyStart);}
        catch(JetStreamApiException failure){throw metadataFailure(failure);}
        catch(IllegalStateException failure){throw connectionFailure(failure);}
    }
    private void prepareStream(boolean allowCreate,boolean emptyStart)throws Exception{
        StreamInfo info;
        try{info=management.getStreamInfo(streamName());}
        catch(JetStreamApiException e){
            if(e.getApiErrorCode()==10059&&(!allowCreate||confirmed!=null))throw missingStream(e);
            if(e.getApiErrorCode()!=10059||!allowCreate)throw e;Set<String> subjects=new TreeSet<>();for(String namespace:settings.namespaces())subjects.add(namespace+".*");
            try{info=management.addStream(StreamConfiguration.builder().name(streamName()).description(binding).subjects(subjects).storageType(StorageType.File).retentionPolicy(RetentionPolicy.Limits).discardPolicy(DiscardPolicy.New).replicas(replicas()).build());}
            catch(JetStreamApiException race){info=management.getStreamInfo(streamName());}
        }
        String preparedIdentity=streamIdentity(info);
        if (emptyStart && (info.getStreamState() == null || info.getStreamState().getMsgCount() != 0
                || info.getStreamState().getLastSequence() != 0)) {
            throw new SyncFailure("JETSTREAM_OFFLINE_START_REQUIRES_EMPTY_STREAM", "MESSAGE_PUBLICATION", false,
                    "The stream already has publication history");
        }
        identity=preparedIdentity;
    }

    private String streamIdentity(StreamInfo info)throws SyncFailure{
        StreamConfiguration config=info.getConfiguration();Set<String> expected=new TreeSet<>();for(String namespace:settings.namespaces())expected.add(namespace+".*");
        if(config.getStorageType()!=StorageType.File||config.getRetentionPolicy()!=RetentionPolicy.Limits||config.getDiscardPolicy()!=DiscardPolicy.New||!Duration.ZERO.equals(config.getMaxAge())||!new TreeSet<>(config.getSubjects()).equals(expected)||config.getReplicas()!=replicas()||!Objects.equals(binding,config.getDescription()))throw new SyncFailure("JETSTREAM_CONFIGURATION_REQUIRES_PLAN","MESSAGE_PUBLICATION",false,"Stream ownership, retention, subjects, file storage, or replica count differs");
        if(info.getCreateTime()==null)throw uncertain();
        return "NATS_STREAM_V1:"+streamName()+":"+info.getCreateTime().toInstant()+":"+binding;
    }
    private static SyncFailure missingStream(JetStreamApiException failure){
        return new SyncFailure("MESSAGE_DESTINATION_MISSING_REBUILD_REQUIRED","MESSAGE_PUBLICATION",
                false,"The initialized stream is missing",failure,null,0,null);
    }

    private void verifyStreamIdentity()throws Exception{
        StreamInfo current;
        try{current=management.getStreamInfo(streamName());}
        catch(JetStreamApiException failure){
            if(failure.getApiErrorCode()==10059)throw missingStream(failure);
            throw metadataFailure(failure);
        }
        if(!Objects.equals(identity,streamIdentity(current)))
            throw new SyncFailure("MESSAGE_DESTINATION_CHANGED_REBUILD_REQUIRED","MESSAGE_PUBLICATION",
                    false,"The initialized stream has a different creation identity");
    }

    private void verifyRecordedProgress(String progress)throws Exception{
        if(progress==null)return;
        String[] receipt=parseProgress(progress);
        long sequence=Long.parseLong(receipt[1]);
        MessageInfo previous;
        try{previous=management.getMessage(streamName(),sequence);}
        catch(JetStreamApiException failure){
            if(failure.getApiErrorCode()==10059)throw missingStream(failure);
            if(failure.getErrorCode()==404)throw previousReceiptMissing(failure);
            throw metadataFailure(failure);
        }
        if(previous.getSeq()!=sequence||previous.getData()==null||!Codec.sha256(previous.getData()).equals(receipt[2]))
            throw previousReceiptMissing(null);
    }

    private static SyncFailure previousReceiptMissing(Throwable cause){
        return new SyncFailure("JETSTREAM_PRECEDING_RECEIPT_LOST","MESSAGE_PUBLICATION",
                false,"The last confirmed JetStream sequence or its payload no longer matches the receipt",
                cause,null,0,null);
    }

    private Exception connectionFailure(IllegalStateException failure){
        if(connection.getStatus()==io.nats.client.Connection.Status.CONNECTED)return failure;
        return new SyncFailure("BROKER_CONNECTION_LOST","MESSAGE_PUBLICATION",
                true,"NATS connection closed",failure,null,0,null);
    }

    private static SyncFailure metadataFailure(JetStreamApiException failure){
        boolean retryable=failure.getErrorCode()>=500;
        return new SyncFailure(retryable?"JETSTREAM_METADATA_UNAVAILABLE":"JETSTREAM_METADATA_REJECTED",
                "MESSAGE_PUBLICATION",retryable,"JetStream metadata request failed",failure,null,0,null);
    }

    public void publish(List<Message> messages)throws Exception{
        if(messages.isEmpty())return;
        try{publishConfirmed(messages);}
        catch(IllegalStateException failure){throw connectionFailure(failure);}
    }

    private void publishConfirmed(List<Message> messages)throws Exception{
        verifyStreamIdentity();
        verifyRecordedProgress(confirmed);
        String progress=null;
        for(Message message:messages){Headers headers=new Headers();for(Map.Entry<String,String> header:message.headers.entrySet())headers.add(header.getKey(),header.getValue());if(message.key!=null)headers.add("rivomesh_key",message.key);
            try{
                PublishAck ack=stream.publish(NatsMessage.builder().subject(message.destination).headers(headers).data(message.body).build(),
                        PublishOptions.builder().stream(streamName()).messageId(message.id).build());
                if(!streamName().equals(ack.getStream())||ack.getSeqno()<1)throw uncertain();
                progress="NATS_V1:"+ack.getSeqno()+":"+Codec.sha256(message.body);
            }
            catch(JetStreamApiException e){throw new SyncFailure("JETSTREAM_PUBLISH_REJECTED","MESSAGE_PUBLICATION",e.getErrorCode()>=500,"JetStream rejected publication",e,null,0,null);}
        }
        verifyRecordedProgress(progress);
        verifyStreamIdentity();
        confirmed=progress;
    }
    @Override public String identity(){return identity;}
    @Override public boolean requiresProgress(){return true;}
    @Override public String confirmedProgress(){return confirmed;}
    @Override public void resumeProgress(String progress){
        if(progress!=null)parseProgress(progress);
        confirmed=progress;
    }
    private static String[] parseProgress(String progress){
        if(progress==null||!progress.matches("NATS_V1:[1-9][0-9]{0,18}:[a-f0-9]{64}"))throw uncertain();
        return progress.split(":",3);
    }
    private static IllegalStateException uncertain(){
        return new IllegalStateException("NATS_JETSTREAM_RECOVERY_PUBLICATION_UNCERTAIN");
    }
    void verifyPrecedingCommit(String progress,String identityHash,String event)throws Exception{
        verifyRetained(progress,identityHash,event,"COMMIT");
    }
    @Override public void verifyRetained(String progress,String identityHash,String event,String kind)throws Exception{
        String[] receipt=parseProgress(progress);
        String name=streamName();
        String before=streamIdentity(management.getStreamInfo(name));
        if(!Codec.sha256(before).equals(identityHash))throw uncertain();
        MessageInfo message;
        long sequence=Long.parseLong(receipt[1]);
        try{message=management.getMessage(name,sequence);}
        catch(JetStreamApiException failure){if(failure.getErrorCode()==404)throw uncertain();throw failure;}
        Headers headers=message.getHeaders();
        if(message.getSeq()!=sequence||headers==null||!event.equals(headers.getFirst("Nats-Msg-Id"))
                ||!kind.equals(headers.getFirst("rivomesh_kind"))||message.getData()==null
                ||!Codec.sha256(message.getData()).equals(receipt[2])
                ||!before.equals(streamIdentity(management.getStreamInfo(name))))throw uncertain();
    }
    public void close()throws Exception{connection.close();}
}
