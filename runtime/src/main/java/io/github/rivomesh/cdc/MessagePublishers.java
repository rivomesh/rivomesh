package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.ConnectorProvider;
import com.rabbitmq.client.*;
import java.net.URI;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;

/** Real broker clients with durable publication acknowledgments. */
public final class MessagePublishers {
    private MessagePublishers(){}
    public static ConfirmedPublisher open(PipelineConfig.Target target,String binding)throws Exception{
        try{
            var provider = provider(target);
            if (provider != null) return MessageConnectors.open(provider, settings(target,provider), binding);
            if(target.product==TargetProduct.IBM_MQ)return new IbmMqMessagePublisher(target);
            if(target.product==TargetProduct.EMQX)return new EmqxMessagePublisher(target,binding);
            if(target.product==TargetProduct.RABBITMQ_STREAM)return target.messaging.superStreamPartitions == 0
                    ? new RabbitStreamMessagePublisher(target,binding) : new RabbitSuperStreamMessagePublisher(target,binding);
            if(target.product==TargetProduct.RABBITMQ)return new Rabbit(target,binding);if(target.product==TargetProduct.KAFKA)return new KafkaMessagePublisher(target,binding);if(target.product==TargetProduct.REDIS_STREAMS)return new RedisMessagePublisher(target,binding);if(target.product==TargetProduct.PULSAR)return new PulsarMessagePublisher(target,binding);if(target.product==TargetProduct.ROCKETMQ)return new RocketMessagePublisher(target,binding);if(target.product==TargetProduct.ACTIVEMQ_ARTEMIS)return new ArtemisMessagePublisher(target,binding);if(target.product==TargetProduct.ACTIVEMQ_CLASSIC)return new ClassicMessagePublisher(target,binding);throw new IllegalArgumentException("MESSAGE_PRODUCT_NOT_ENABLED");}
        catch(Exception e){throw classify(e);}
    }
    private static Exception classify(Exception error){
        if(error instanceof AuthenticationFailureException)return new SyncFailure("BROKER_AUTHENTICATION_REJECTED","MESSAGE_PUBLICATION",false,"Broker rejected authentication",error,null,0,null);
        for(Throwable t=error;t!=null;t=t.getCause())if(t instanceof ShutdownSignalException){Object reason=((ShutdownSignalException)t).getReason();int code=reason instanceof AMQP.Connection.Close?((AMQP.Connection.Close)reason).getReplyCode():reason instanceof AMQP.Channel.Close?((AMQP.Channel.Close)reason).getReplyCode():0;boolean retry=code==0||code==320||code==506||code==541;return new SyncFailure(retry?"BROKER_CONNECTION_LOST":"BROKER_CHANNEL_REJECTED","MESSAGE_PUBLICATION",retry,"Broker channel closed",error,null,0,null);}
        return error;
    }
    public static String binding(String pipeline,String subscription,String generation){return "rivomesh:"+Codec.sha256(pipeline+":"+subscription+":"+generation);}
    private static MessageConnectors.Entry provider(PipelineConfig.Target target) {
        return target.product == TargetProduct.PROVIDED_MESSAGE || target.product == TargetProduct.NATS_JETSTREAM
                ? MessageConnectors.require(target.productId()) : null;
    }
    private static ConnectorProvider.Settings settings(PipelineConfig.Target target, MessageConnectors.Entry entry) {
        return target.product == TargetProduct.NATS_JETSTREAM ? jetStreamSettings(target,target.messaging)
                : target.providedMessageSettings(entry);
    }
    static ConnectorProvider.Settings jetStreamSettings(PipelineConfig.Target target, PipelineConfig.Messaging messaging) {
        var options = new TreeMap<String,String>();
        if (messaging.stream != null) options.put("stream",messaging.stream);
        options.put("replicas",Integer.toString(messaging.replicas));
        return new ConnectorProvider.Settings(target.url,target.username,target.password,messaging.token,messaging.endpoints,
                Set.copyOf(target.mappings.values()),options,messaging.connectTimeoutMillis,messaging.requestTimeoutMillis,messaging.autoCreate);
    }
    /** Connections and capability reads; Artemis also uses an ephemeral management reply channel. No business resources are created. */
    public static void check(PipelineConfig.Target target)throws Exception{
        var provider = provider(target);
        if (provider != null) {
            MessageConnectors.probe(provider, settings(target,provider));
            return;
        }
        if(target.product==TargetProduct.IBM_MQ){
            try (var publisher = new IbmMqMessagePublisher(target)) { publisher.require(java.util.Set.of()); }
            return;
        }
        if(target.product==TargetProduct.EMQX){EmqxMessagePublisher.check(target);return;}
        if(target.product==TargetProduct.RABBITMQ_STREAM){
            var settings=RabbitStreamMessagePublisher.settings(target.url,target.username,target.password,target.messaging.stream,
                    target.messaging.maxMessageBytes);
            var names = target.messaging.superStreamPartitions == 0 ? List.of(settings.stream())
                    : RabbitSuperStreamMessagePublisher.verifyTopology(settings, target.messaging.superStreamPartitions);
            for (String name : names)
                try (var wire = new io.github.rivomesh.transport.rabbitstream.RabbitStreamIngress(settings.forStream(name))) {
                    wire.extent();
                }
            return;
        }
        if(target.product==TargetProduct.PULSAR){PulsarMessagePublisher.check(target);return;}
        if(target.product==TargetProduct.ROCKETMQ){RocketMessagePublisher.check(target);return;}
        if(target.product==TargetProduct.ACTIVEMQ_ARTEMIS){ArtemisMessagePublisher.check(target);return;}
        if(target.product==TargetProduct.ACTIVEMQ_CLASSIC){ClassicMessagePublisher.check(target);return;}
        if(target.product==TargetProduct.KAFKA){KafkaMessagePublisher.check(target);return;}
        if(target.product==TargetProduct.REDIS_STREAMS){RedisMessagePublisher.check(target);return;}
        if(target.product==TargetProduct.RABBITMQ)try(Rabbit publisher=new Rabbit(target,null)){if(publisher.receipts!=null)publisher.receipts.checkBroker(publisher.connection);return;}
        throw new IllegalArgumentException("MESSAGE_PRODUCT_NOT_ENABLED");
    }
    static final class Rabbit implements ConfirmedPublisher {
        final com.rabbitmq.client.Connection connection;final Channel channel;final PipelineConfig.Messaging settings;final AtomicBoolean returned=new AtomicBoolean();final Set<String> prepared=new HashSet<>();
        final RabbitReceiptStream receipts;
        String confirmed;
        private boolean verifyOnFirstSend;
        Rabbit(PipelineConfig.Target target,String binding)throws Exception{
            settings=target.messaging;ConnectionFactory factory=new ConnectionFactory();factory.setUri(target.url);factory.setUsername(target.username);factory.setPassword(target.password==null?"":target.password);factory.setAutomaticRecoveryEnabled(false);factory.setTopologyRecoveryEnabled(false);factory.setConnectionTimeout(settings.connectTimeoutMillis);factory.setHandshakeTimeout(settings.connectTimeoutMillis);factory.setChannelRpcTimeout(settings.requestTimeoutMillis);factory.setRequestedHeartbeat(20);
            if("amqps".equals(new URI(target.url).getScheme()))factory.enableHostnameVerification();
            List<Address> addresses=new ArrayList<>();List<String> endpoints=new ArrayList<>();endpoints.add(target.url);endpoints.addAll(settings.endpoints);URI first=new URI(target.url);
            for(String endpoint:endpoints){URI uri=new URI(endpoint);if(!Objects.equals(first.getScheme(),uri.getScheme())||!Objects.equals(first.getRawPath(),uri.getRawPath()))throw new IllegalArgumentException("RABBIT_ENDPOINT_VHOST_OR_TLS_MISMATCH");addresses.add(new Address(uri.getHost(),uri.getPort()<0?("amqps".equals(uri.getScheme())?5671:5672):uri.getPort()));}
            receipts=settings.rabbitReceiptStream?new RabbitReceiptStream(target,binding,factory.getVirtualHost()):null;
            try{connection=factory.newConnection(addresses,"rivomesh-"+target.id);}
            catch(Exception failed){if(receipts!=null)receipts.close();throw failed;}
            Channel opened=null;
            try{opened=connection.createChannel();opened.confirmSelect();opened.addReturnListener((ReturnCallback)message->returned.set(true));channel=opened;}
            catch(Exception e){connection.abort();if(receipts!=null)receipts.close();throw e;}
        }
        public void prepare(Set<String> destinations)throws Exception{
            try{
                if(settings.rabbitOfflineOrigin!=null){prepareOfflineQueues(destinations);return;}
                if(receipts!=null)receipts.prepare(connection,channel,settings.autoCreate,settings.replicas);
                for(String destination:destinations)if(!prepared.contains(destination)){if(settings.autoCreate){Map<String,Object> args=new HashMap<>();args.put("x-queue-type",settings.queueType);args.put("x-overflow","reject-publish");if("quorum".equals(settings.queueType))args.put("x-quorum-initial-group-size",settings.replicas);channel.queueDeclare(destination,true,false,false,args);}else channel.queueDeclarePassive(destination);prepared.add(destination);}}
            catch(Exception e){throw classify(e);}
        }
        public void require(Set<String> destinations)throws Exception{
            try{
                if(settings.rabbitOfflineOrigin!=null){prepareOfflineQueues(destinations);return;}
                if(receipts!=null)receipts.prepare(connection,channel,false,settings.replicas);
                for(String destination:destinations)if(!prepared.contains(destination)){channel.queueDeclarePassive(destination);prepared.add(destination);}}
            catch(Exception e){Exception classified=classify(e);if(classified instanceof SyncFailure&&!((SyncFailure)classified).retryable)throw new SyncFailure("MESSAGE_DESTINATION_MISSING_REBUILD_REQUIRED","MESSAGE_PUBLICATION",false,"An initialized queue is missing or inaccessible; a recovery plan is required",e,null,0,null);throw classified;}
        }
        private void prepareOfflineQueues(Set<String> destinations)throws Exception{
            if(confirmed==null||receipts==null)throw new IllegalStateException("RABBIT_OFFLINE_ORIGIN_JOURNAL_REQUIRED");
            if(!"4.3.8".equals(String.valueOf(connection.getServerProperties().get("version"))))
                throw new IllegalStateException("RABBIT_OFFLINE_BROKER_VERSION_UNSUPPORTED");
            receipts.prepare(connection,channel,false,settings.replicas);
            for(String destination:destinations)if(!prepared.contains(destination)){
                receipts.requireOfflineResources(destination,settings.rabbitOfflineOrigin);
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
            for(Message message:messages){Map<String,Object> headers=new HashMap<>(message.headers);if(message.key!=null)headers.put("rivomesh_key",message.key);AMQP.BasicProperties properties=new AMQP.BasicProperties.Builder().contentType("application/json").contentEncoding("utf-8").deliveryMode(2).messageId(message.id).headers(headers).build();channel.basicPublish("",message.destination,true,properties,message.body);}
            channel.waitForConfirmsOrDie(settings.requestTimeoutMillis);
            if(returned.get())throw new SyncFailure("RABBIT_UNROUTABLE","MESSAGE_PUBLICATION",false,"Mandatory publication was returned; validate consumer history and a recovery plan before resuming");
            if(receipts!=null&&!messages.isEmpty()&&RabbitReceiptStream.terminal(messages.getLast())){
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
    }
}
