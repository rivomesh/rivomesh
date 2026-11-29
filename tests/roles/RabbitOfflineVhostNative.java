import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Delivery;
import com.rabbitmq.client.ShutdownSignalException;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.RabbitOfflineOriginReview;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/** Direct AMQP fixture for the dedicated-vhost prerequisite. */
public final class RabbitOfflineVhostNative {
    public static void main(String[] args)throws Exception{
        var mode=args[0];
        var stream=args[3];
        var nonce=args[4];
        var factory=new ConnectionFactory();
        factory.setHost(args[1]);
        factory.setPort(Integer.parseInt(args[2]));
        factory.setVirtualHost(System.getenv("FIXTURE_RABBIT_VHOST"));
        factory.setUsername(System.getenv("FIXTURE_RABBIT_USERNAME"));
        factory.setPassword(System.getenv("FIXTURE_RABBIT_PASSWORD"));
        factory.setAutomaticRecoveryEnabled(false);
        factory.setConnectionTimeout(2500);
        factory.setHandshakeTimeout(2500);
        var connectionName=System.getenv("FIXTURE_RABBIT_CLIENT_NAME");
        if("connection-refused".equals(mode)||"connection-limit".equals(mode)){
            try(var connection=factory.newConnection(connectionName)){
                throw new AssertionError("Rabbit unexpectedly admitted the connection");
            }catch(Exception refused){
                check(reply(refused)==530||"connection-limit".equals(mode)&&refused instanceof java.io.IOException,
                        "Expected native Rabbit connection restriction, observed "+reply(refused));
            }
            print(Map.of("nativeConnectionRefused",true));
            return;
        }
        try(var connection=factory.newConnection(connectionName)){
            switch(mode){
                case "preseed-product-origin","preseed-product-append","preseed-multibroker-origin",
                     "preseed-multibroker-append","append-foreign-origin-history" -> {
                    var origin=RabbitOfflineOriginReview.expected("fixture-rabbit-origin","rabbit","fixture-generation",nonce);
                    check(origin.virtualHost().equals(factory.getVirtualHost()),"Prepared installer vhost matches product scope");
                    try(var sender=connection.createChannel()){
                        if(!"append-foreign-origin-history".equals(mode)){
                            sender.queueDeclare(origin.stream(),true,false,false,Map.of("x-queue-type","stream",
                                    "x-initial-cluster-size",mode.startsWith("preseed-multibroker-")?3:1,"x-rivomesh-offline-nonce",nonce,
                                    "x-max-length-bytes",16*1024*1024,"x-stream-max-segment-size-bytes",1024*1024));
                            send(sender,origin.stream(),origin.eventId(),origin.body());
                            if(mode.endsWith("-append")){
                                for(String queue:java.util.List.of("events.__schema","events.__transactions","events.items"))
                                    sender.queueDeclare(queue,true,false,false,Map.of("x-queue-type","classic",
                                            "x-overflow","reject-publish","x-rivomesh-offline-nonce",nonce));
                            }
                        }else{
                            send(sender,origin.stream(),"foreign-history","unbound data");
                        }
                    }
                    print(Map.of("nativePreparedOrigin",true));
                }
                case "verify-multibroker-origin" -> {
                    var origin=RabbitOfflineOriginReview.expected("fixture-rabbit-origin","rabbit","fixture-generation",nonce);
                    requireAt(connection,origin.stream(),0L,origin.eventId(),origin.body());
                    print(Map.of("originalMarkerSurvived",true));
                }
                case "hold-multibroker-publisher" -> {
                    var signal=Path.of(System.getenv("FIXTURE_RABBIT_CONTROL"));
                    Files.writeString(signal.resolve("ready"),"publisher authenticated");
                    long expires=System.nanoTime()+TimeUnit.SECONDS.toNanos(65);
                    boolean published=false;
                    while(!Files.isRegularFile(signal.resolve("release"))&&System.nanoTime()<expires){
                        check(connection.isOpen(),"Publisher socket unexpectedly closed");
                        if(!published&&Files.isRegularFile(signal.resolve("publish"))){
                            try(var sender=connection.createChannel()){send(sender,stream,connectionName,nonce);}
                            Files.writeString(signal.resolve("confirmed"),"broker confirmed the marker");
                            published=true;
                        }
                        Thread.sleep(30);
                    }
                    check(Files.isRegularFile(signal.resolve("release")),"Timed out holding the test publisher");
                }
                case "initialize","preseed-activation" -> {
                    try(var sender=connection.createChannel()){
                        sender.queueDeclare(stream,true,false,false,Map.of(
                                "x-queue-type","stream","x-initial-cluster-size",1,"x-rivomesh-instance",nonce));
                        send(sender,stream,"PUBLICATION_START",nonce);
                        if("initialize".equals(mode))publishBusiness(sender);
                    }
                    requireAt(connection,stream,0L,"PUBLICATION_START",nonce);
                    print(Map.of("initialMarkerOffset",0));
                }
                case "read-only" -> {
                    forbidden(connection,channel->send(channel,stream,"unexpected","forbidden"));
                    forbidden(connection,channel->channel.queueDelete(stream));
                    try(var channel=connection.createChannel()){
                        var received=channel.basicGet("events.fixture",false);
                        check(received!=null&&"business-order".equals(body(received.getBody())),"Read-only business delivery is available");
                        channel.basicReject(received.getEnvelope().getDeliveryTag(),true);
                    }
                    print(Map.of("unrelatedDefaultExchangeWriteDenied",true,"unrelatedQueueDeletionDenied",true,
                            "readOnlyBusinessDelivery",true));
                }
                case "read-stream-suffix" -> {
                    forbidden(connection,channel->send(channel,stream,"unexpected","forbidden"));
                    forbidden(connection,channel->channel.queueDelete(stream));
                    requireAt(connection,stream,1L,"stream-business-event","stream-business-event");
                    print(Map.of("readOnlyAmqpConsumerReceivedNativeStreamSuffix",true));
                }
                case "read-product-append" -> {
                    var kinds=new java.util.ArrayList<String>();
                    try(var channel=connection.createChannel()){
                        for(String queue:java.util.List.of("events.__schema","events.__transactions","events.items")){
                            for(;;){
                                var received=channel.basicGet(queue,false);
                                if(received==null)break;
                                var event=Codec.JSON.readTree(received.getBody());
                                kinds.add(event.path("kind").asText());
                                if(!"SCHEMA".equals(event.path("kind").asText()))
                                    check(event.path("sequence").asInt()>=2,"No source transaction at/before the introduced cut");
                                channel.basicAck(received.getEnvelope().getDeliveryTag(),false);
                            }
                        }
                    }
                    print(Map.of("businessEvents",kinds));
                }
                case "hold","hold-reader","activate-writer" -> {
                    Path signal=Path.of(System.getenv("FIXTURE_RABBIT_CONTROL"));
                    if(!"hold-reader".equals(mode)){
                        var challenge=connection.createChannel();
                        challenge.queueDeclare("rivo.probe."+connectionName,false,true,true,
                                Map.of("x-offline-proof",connectionName));
                    }
                    Files.writeString(signal.resolve("amqp-ready"),"ready");
                    long expires=System.nanoTime()+TimeUnit.SECONDS.toNanos(25);
                    boolean published=false;
                    while(!Files.isRegularFile(signal.resolve("amqp-release"))&&System.nanoTime()<expires){
                        if("activate-writer".equals(mode)&&!published&&Files.isRegularFile(signal.resolve("publish-approved"))){
                            requireAt(connection,stream,0L,"PUBLICATION_START",nonce);
                            try(var sender=connection.createChannel()){publishBusiness(sender);}
                            Files.writeString(signal.resolve("published"),"confirmed");
                            published=true;
                        }
                        Thread.sleep(30);
                    }
                    check(Files.isRegularFile(signal.resolve("amqp-release")),"Timed out holding the single writer connection");
                }
                case "resume" -> {
                    requireAt(connection,stream,0L,"PUBLICATION_START",nonce);
                    try(var sender=connection.createChannel()){
                        send(sender,stream,"TERMINAL_RECEIPT","first-receipt");
                    }
                    requireAt(connection,stream,1L,"TERMINAL_RECEIPT","first-receipt");
                    print(Map.of("originalMarkerSurvived",true,"newReceiptOffset",1));
                }
                case "cached" -> {
                    var sender=connection.createChannel();
                    send(sender,stream,"first-allowed","cached-permission-probe");
                    Path signal=Path.of(System.getenv("FIXTURE_RABBIT_CONTROL"));
                    Files.writeString(signal.resolve("cache-ready"),"ready");
                    long expires=System.nanoTime()+TimeUnit.SECONDS.toNanos(20);
                    while(!Files.isRegularFile(signal.resolve("cache-revoked"))&&System.nanoTime()<expires)Thread.sleep(30);
                    check(Files.isRegularFile(signal.resolve("cache-revoked")),"Permission update was not observed");
                    boolean retained;
                    try{send(sender,stream,"after-revocation","cached-permission-probe");retained=true;}
                    catch(Exception failure){if(reply(failure)!=403)throw failure;retained=false;}
                    try{sender.abort();}catch(Exception ignored){/* May be closed by the expected refusal. */}
                    print(Map.of("existingSocketRetainedWriteAfterRevocation",retained));
                }
                case "write-denied" -> {
                    forbidden(connection,channel->send(channel,stream,"unexpected","forbidden"));
                    print(Map.of("freshSocketDeniedAfterRevocation",true));
                }
                default -> throw new IllegalArgumentException("Unknown native fixture case");
            }
        }
    }

    private static void forbidden(Connection connection,ChannelAction action)throws Exception{
        var channel=connection.createChannel();
        try{
            action.run(channel);
            throw new AssertionError("Rabbit unexpectedly allowed an operation");
        }catch(Exception rejected){
            check(reply(rejected)==403,"Expected Rabbit access refusal, observed "+reply(rejected));
        }finally{
            try{channel.abort();}catch(Exception ignored){/* Expected Rabbit channel closure. */}
        }
    }

    private static void send(Channel sender,String stream,String id,String value)throws Exception{
        sender.confirmSelect();
        sender.basicPublish("",stream,true,new AMQP.BasicProperties.Builder()
                .messageId(id).deliveryMode(2).build(),value.getBytes(StandardCharsets.UTF_8));
        sender.waitForConfirmsOrDie(3500);
    }

    private static void publishBusiness(Channel sender)throws Exception{
        sender.queueDeclare("events.fixture",true,false,false,Map.of("x-queue-type","classic"));
        send(sender,"events.fixture","business","business-order");
    }

    private static void requireAt(Connection connection,String stream,long offset,String id,String value)throws Exception{
        try(var channel=connection.createChannel()){
            channel.basicQos(1);
            var delivery=new CompletableFuture<Delivery>();
            channel.basicConsume(stream,false,Map.of("x-stream-offset",offset),
                    (tag,record)->delivery.complete(record),tag->delivery.cancel(false));
            var record=delivery.get(6,TimeUnit.SECONDS);
            var position=record.getProperties().getHeaders().get("x-stream-offset");
            check(position instanceof Number number&&number.longValue()==offset
                    &&id.equals(record.getProperties().getMessageId())&&value.equals(body(record.getBody())),
                    "Unexpected retained stream offset, identity or body");
        }
    }

    private static String body(byte[] bytes){return new String(bytes,StandardCharsets.UTF_8);}

    private static int reply(Throwable error){
        for(Throwable cause=error;cause!=null;cause=cause.getCause()){
            if(cause instanceof ShutdownSignalException shutdown){
                if(shutdown.getReason() instanceof AMQP.Channel.Close channel)return channel.getReplyCode();
                if(shutdown.getReason() instanceof AMQP.Connection.Close connection)return connection.getReplyCode();
            }
        }
        return 0;
    }

    private static void print(Map<String,?> result){System.out.println(Codec.encode(result));}
    private static void check(boolean accepted,String description){if(!accepted)throw new AssertionError(description);}

    @FunctionalInterface private interface ChannelAction {void run(Channel channel)throws Exception;}
}
