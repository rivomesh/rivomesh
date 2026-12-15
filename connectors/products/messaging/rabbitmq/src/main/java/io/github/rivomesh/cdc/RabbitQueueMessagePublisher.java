package io.github.rivomesh.cdc;

import io.github.rivomesh.SyncFailure;
import com.rabbitmq.client.*;
import java.net.URI;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;

/** Publishes confirmed AMQP messages and retains the protocol receipt when enabled. */
public final class RabbitQueueMessagePublisher implements ConfirmedPublisher {
    final com.rabbitmq.client.Connection connection;final Channel channel;final Settings settings;final AtomicBoolean returned=new AtomicBoolean();final Set<String> prepared=new HashSet<>();
    final RabbitReceiptStream receipts;
    String confirmed;
    private boolean verifyOnFirstSend;
    public record Settings(String endpoint, String username, String password, String targetId,
                           List<String> endpoints, String adminUrl, int connectTimeoutMillis,
                           int requestTimeoutMillis, boolean retainReceipts, boolean autoCreate,
                           String queueType, int replicas, String offlineOrigin, String exchange, Set<String> terminalKinds, String ca) {}

    RabbitQueueMessagePublisher(Settings settings,String binding)throws Exception{
        this.settings=settings;ConnectionFactory factory=new ConnectionFactory();factory.setUri(settings.endpoint);factory.setUsername(settings.username);factory.setPassword(settings.password==null?"":settings.password);factory.setAutomaticRecoveryEnabled(false);factory.setTopologyRecoveryEnabled(false);factory.setConnectionTimeout(settings.connectTimeoutMillis);factory.setHandshakeTimeout(settings.connectTimeoutMillis);factory.setChannelRpcTimeout(settings.requestTimeoutMillis);factory.setRequestedHeartbeat(20);
        if ("amqps".equals(new URI(settings.endpoint).getScheme())) {
            if (settings.ca != null) factory.useSslProtocol(io.github.rivomesh.api.BrokerCa.context(settings.ca));
            factory.enableHostnameVerification();
        }
        List<Address> addresses=new ArrayList<>();List<String> endpoints=new ArrayList<>();endpoints.add(settings.endpoint);endpoints.addAll(settings.endpoints);URI first=new URI(settings.endpoint);
        for(String endpoint:endpoints){URI uri=new URI(endpoint);if(!Objects.equals(first.getScheme(),uri.getScheme())||!Objects.equals(first.getRawPath(),uri.getRawPath()))throw new IllegalArgumentException("RABBIT_ENDPOINT_VHOST_OR_TLS_MISMATCH");addresses.add(new Address(uri.getHost(),uri.getPort()<0?("amqps".equals(uri.getScheme())?5671:5672):uri.getPort()));}
        receipts=settings.retainReceipts?new RabbitReceiptStream(settings,binding,factory.getVirtualHost()):null;
        try{connection=factory.newConnection(addresses,"rivomesh-"+settings.targetId);}
        catch(Exception failed){if(receipts!=null)receipts.close();throw failed;}
        Channel opened=null;
        try{opened=connection.createChannel();opened.confirmSelect();opened.addReturnListener((ReturnCallback)message->returned.set(true));channel=opened;}
        catch(Exception e){connection.abort();if(receipts!=null)receipts.close();throw e;}
    }
    static void check(Settings settings) throws Exception {
        try (var publisher = new RabbitQueueMessagePublisher(settings, null)) {
            if (publisher.receipts != null) publisher.receipts.checkBroker(publisher.connection);
        }
    }

    public void prepare(Set<String> destinations) throws Exception {
        try {
            prepareDestinations(destinations, settings.autoCreate);
        } catch (Exception failure) {
            throw classify(failure);
        }
    }

    public void require(Set<String> destinations) throws Exception {
        try {
            prepareDestinations(destinations, false);
        } catch (Exception failure) {
            Exception classified = classify(failure);
            if (settings.exchange == null && classified instanceof SyncFailure blocked && !blocked.retryable)
                throw new SyncFailure("MESSAGE_DESTINATION_MISSING_REBUILD_REQUIRED", "MESSAGE_PUBLICATION", false,
                        "An initialized queue is missing or inaccessible; a recovery plan is required", failure, null, 0, null);
            throw classified;
        }
    }

    private void prepareDestinations(Set<String> destinations, boolean allowCreate) throws Exception {
        if (settings.offlineOrigin != null) {
            prepareOfflineQueues(destinations);
            return;
        }
        if (receipts != null) receipts.prepare(connection, channel, allowCreate, settings.replicas);
        if (settings.exchange != null) return;
        for (String destination : destinations) {
            if (prepared.contains(destination)) continue;
            if (allowCreate) {
                Map<String, Object> arguments = new HashMap<>();
                arguments.put("x-queue-type", settings.queueType);
                arguments.put("x-overflow", "reject-publish");
                if ("quorum".equals(settings.queueType))
                    arguments.put("x-quorum-initial-group-size", settings.replicas);
                channel.queueDeclare(destination, true, false, false, arguments);
            } else {
                channel.queueDeclarePassive(destination);
            }
            prepared.add(destination);
        }
    }

    private void prepareOfflineQueues(Set<String> destinations)throws Exception{
        if(confirmed==null||receipts==null)throw new IllegalStateException("RABBIT_OFFLINE_ORIGIN_JOURNAL_REQUIRED");
        if(!"4.3.8".equals(String.valueOf(connection.getServerProperties().get("version"))))
            throw new IllegalStateException("RABBIT_OFFLINE_BROKER_VERSION_UNSUPPORTED");
        receipts.prepare(connection,channel,false,settings.replicas);
        for(String destination:destinations)if(!prepared.contains(destination)){
            receipts.requireOfflineResources(destination,settings.offlineOrigin);
            channel.queueDeclarePassive(destination);
            prepared.add(destination);
        }
    }
    public void publish(List<Message> messages)throws Exception{
        try{
        if(receipts!=null&&confirmed!=null&&!messages.isEmpty()){
            String kind=messages.getFirst().headers.get("rivomesh_kind");
            if(verifyOnFirstSend||"BEGIN".equals(kind)||"SNAPSHOT_BEGIN".equals(kind)){
                receipts.requireRecorded(connection,confirmed);
                verifyOnFirstSend=false;
            }
        }
        returned.set(false);
        String exchange = settings.exchange == null ? "" : settings.exchange;
        for(Message message:messages){Map<String,Object> headers=new HashMap<>(message.headers);if(message.key!=null)headers.put("rivomesh_key",message.key);AMQP.BasicProperties properties=new AMQP.BasicProperties.Builder().contentType("application/json").contentEncoding("utf-8").deliveryMode(2).messageId(message.id).headers(headers).build();channel.basicPublish(exchange,message.destination,true,properties,message.body);}
        channel.waitForConfirmsOrDie(settings.requestTimeoutMillis);
        if(returned.get())throw new SyncFailure("RABBIT_UNROUTABLE","MESSAGE_PUBLICATION",false,"Mandatory publication was returned; verify the destination routing and consumer history before resuming");
        if(receipts!=null&&!messages.isEmpty()&&RabbitReceiptStream.terminal(messages.getLast(), settings.terminalKinds)){
            String next=receipts.retain(connection,channel,messages.getLast(),settings.requestTimeoutMillis);
            if(returned.get())throw new IllegalStateException("RABBIT_RECOVERY_PUBLICATION_UNCERTAIN");
            confirmed=next;
        }
        }catch(Exception e){throw classify(e);}
    }
    @Override public String identity(){return receipts==null?null:receipts.identity();}
    @Override public String confirmedProgress(){return confirmed;}
    @Override public void resumeProgress(String progress){
        if(progress!=null){
            if(receipts==null)throw new IllegalStateException("RABBIT_RECEIPT_STREAM_CONFIGURATION_REQUIRED");
            RabbitReceiptStream.parseProgress(progress);
        }
        confirmed=progress;
        verifyOnFirstSend=progress!=null;
    }
    void verifyPrecedingCommit(String progress,String identityHash,String event)throws Exception{
        verifyRetained(progress,identityHash,event,"COMMIT");
    }
    @Override public void verifyRetained(String progress,String identityHash,String event,String kind)throws Exception{
        if(receipts==null)throw new IllegalStateException("RABBIT_RECEIPT_STREAM_CONFIGURATION_REQUIRED");
        receipts.verify(connection,progress,identityHash,event,kind);
    }
    public void close(){try{connection.abort();}finally{if(receipts!=null)receipts.close();}}
    static Exception classify(Exception error){
        if(error instanceof AuthenticationFailureException)return new SyncFailure("BROKER_AUTHENTICATION_REJECTED","MESSAGE_PUBLICATION",false,"Broker rejected authentication",error,null,0,null);
        for(Throwable t=error;t!=null;t=t.getCause())if(t instanceof ShutdownSignalException){Object reason=((ShutdownSignalException)t).getReason();int code=reason instanceof AMQP.Connection.Close?((AMQP.Connection.Close)reason).getReplyCode():reason instanceof AMQP.Channel.Close?((AMQP.Channel.Close)reason).getReplyCode():0;boolean retry=code==0||code==320||code==506||code==541;return new SyncFailure(retry?"BROKER_CONNECTION_LOST":"BROKER_CHANNEL_REJECTED","MESSAGE_PUBLICATION",retry,"Broker channel closed",error,null,0,null);}
        return error;
    }
}
