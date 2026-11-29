import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Delivery;
import com.rabbitmq.stream.Address;
import com.rabbitmq.stream.Environment;
import com.rabbitmq.stream.Constants;
import com.rabbitmq.stream.NoOffsetException;
import com.rabbitmq.stream.OffsetSpecification;
import com.rabbitmq.stream.impl.Client;
import io.github.rivomesh.cdc.Codec;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** Demonstrates the distinction between a chunk ID and the tail of committed message entries. */
public final class RabbitStreamChunkNative {
    public static void main(String[] arguments)throws Exception{
        int streamPort=Integer.parseInt(arguments[0]);
        int amqpPort=Integer.parseInt(arguments[1]);
        String stream=arguments[2];
        String vhost=System.getenv("FIXTURE_RABBIT_VHOST"),user=System.getenv("FIXTURE_RABBIT_USERNAME");
        String password=System.getenv("FIXTURE_RABBIT_PASSWORD");
        if(arguments.length==5){
            direct(streamPort,vhost,user,password,stream,arguments[3],arguments[4]);
            return;
        }
        long first,committedChunk;
        Long committedOffset;
        try(var environment=Environment.builder().host("127.0.0.1").port(streamPort)
                .addressResolver(address->new Address("127.0.0.1",streamPort))
                .virtualHost(vhost).username(user).password(password).rpcTimeout(Duration.ofSeconds(3)).build()){
            environment.streamCreator().stream(stream).initialMemberCount(1).create();
            try(var producer=environment.producerBuilder().stream(stream).batchSize(2).subEntrySize(2)
                    .batchPublishingDelay(Duration.ofSeconds(1)).build()){
                var confirmations=new CountDownLatch(2);
                var rejected=new AtomicBoolean();
                for(String message:List.of("origin","extra")){
                    producer.send(producer.messageBuilder().addData(message.getBytes(StandardCharsets.UTF_8)).build(),status->{
                        if(!status.isConfirmed())rejected.set(true);
                        confirmations.countDown();
                    });
                }
                require(confirmations.await(6,TimeUnit.SECONDS)&&!rejected.get(),"The broker confirmed the two-message sub-entry");
            }
            var stats=environment.queryStreamStats(stream);
            first=stats.firstOffset();
            committedChunk=stats.committedChunkId();
            try{committedOffset=stats.committedOffset();}
            catch(NoOffsetException unavailable){committedOffset=null;}
        }

        var factory=new ConnectionFactory();
        factory.setHost("127.0.0.1");
        factory.setPort(amqpPort);
        factory.setVirtualHost(vhost);
        factory.setUsername(user);
        factory.setPassword(password);
        factory.setAutomaticRecoveryEnabled(false);
        factory.setConnectionTimeout(2500);
        factory.setHandshakeTimeout(2500);
        long firstLast,secondLast;
        try(var connection=factory.newConnection();var channel=connection.createChannel()){
            var seen=new LinkedBlockingQueue<Delivery>();
            channel.basicQos(2);
            channel.basicConsume(stream,false,Map.of("x-stream-offset","last"),(tag,delivery)->seen.offer(delivery),tag->{});
            var origin=seen.poll(5,TimeUnit.SECONDS);
            var extra=seen.poll(5,TimeUnit.SECONDS);
            require(origin!=null&&extra!=null,"The native final chunk contains two separate deliveries");
            firstLast=offset(origin);
            secondLast=offset(extra);
            require("origin".equals(new String(origin.getBody(),StandardCharsets.UTF_8))
                    &&"extra".equals(new String(extra.getBody(),StandardCharsets.UTF_8)),"The retained records keep their order and payload");
        }
        require(first==0L&&committedChunk==0L&&firstLast==0L&&secondLast==1L,"Two records share the same committed chunk");
        var report=new java.util.LinkedHashMap<>(Map.of("streamFirstOffset",first,"streamCommittedChunkId",committedChunk,
                "streamCommittedOffsetPresent",committedOffset!=null,"amqpLastChunkOffsets",List.of(firstLast,secondLast)));
        if(committedOffset!=null)report.put("streamCommittedOffset",committedOffset);
        System.out.println(Codec.encode(report));
    }

    private static void direct(int port,String vhost,String user,String password,String stream,String mode,String expected)throws Exception{
        boolean publish="single-writer".equals(mode);
        var observed=new CompletableFuture<String>();
        var confirmed=new CompletableFuture<Long>();
        var parameters=new Client.ClientParameters().host("127.0.0.1").port(port).virtualHost(vhost).username(user).password(password)
                .rpcTimeout(Duration.ofSeconds(3)).clientProperty("connection_name",System.getenv("FIXTURE_RABBIT_CLIENT_NAME"))
                .messageListener((subscription,offset,ts,chunk,context,message)->{
                    if(offset==0L)observed.complete(new String(message.getBodyAsBinary(),StandardCharsets.UTF_8));
                }).publishConfirmListener((publisher,id)->confirmed.complete(id))
                .publishErrorListener((publisher,id,code)->confirmed.completeExceptionally(new IllegalStateException("Publish refused "+code)));
        try(var client=new Client(parameters)){
            var stats=client.streamStats(stream);
            require(stats.isOk()&&Long.valueOf(0).equals(stats.getInfo().get("first_chunk_id"))
                    &&Long.valueOf(0).equals(stats.getInfo().get("committed_offset")),"Exact sole committed marker");
            require(client.subscribe((byte)1,stream,OffsetSpecification.offset(0),1).isOk(),"Subscribe on inspected socket");
            require(expected.equals(observed.get(5,TimeUnit.SECONDS)),"The retained bytes match the original AMQP marker");
            require(client.unsubscribe((byte)1).isOk(),"Read completed without storing a consumer offset");
            var producer=client.declarePublisher((byte)3,"rivomesh-detached-fixture",stream);
            if(!publish){
                require(producer.getResponseCode()==Constants.RESPONSE_CODE_ACCESS_REFUSED,"Authentic native Stream ACL refusal");
                System.out.println(Codec.encode(Map.of("directStreamObserverCommittedOffset",0L,
                        "sameMarkerAcrossProtocols",true,"directStreamPublisherDenied",true)));
                return;
            }
            require(producer.isOk(),"The dedicated writer declares its producer without a second socket");
            Path control=Path.of(System.getenv("FIXTURE_RABBIT_CONTROL"));
            Files.writeString(control.resolve("stream-writer-ready"),"ready");
            long until=System.nanoTime()+TimeUnit.SECONDS.toNanos(16);
            while(!Files.isRegularFile(control.resolve("stream-writer-approved"))&&System.nanoTime()<until)Thread.sleep(30);
            require(Files.isRegularFile(control.resolve("stream-writer-approved")),"The fixture operator approved the next native event");
            var message=client.messageBuilder().properties().messageId("stream-business-event").messageBuilder()
                    .addData("stream-business-event".getBytes(StandardCharsets.UTF_8)).build();
            client.publish((byte)3,List.of(message),ignored->1L);
            require(confirmed.get(6,TimeUnit.SECONDS)==1L,"The same socket confirms the suffix");
            require(Long.valueOf(1).equals(client.streamStats(stream).getInfo().get("committed_offset")),"Committed suffix advanced to 1");
            Files.writeString(control.resolve("stream-writer-published"),"confirmed");
            until=System.nanoTime()+TimeUnit.SECONDS.toNanos(15);
            while(!Files.isRegularFile(control.resolve("stream-writer-release"))&&System.nanoTime()<until)Thread.sleep(30);
            require(Files.isRegularFile(control.resolve("stream-writer-release")),"The read-only consumer confirmed arrival before releasing writer");
        }
        System.out.println(Codec.encode(Map.of("singleStreamSocketVerifiedAndPublished",true,"firstBusinessOffset",1L)));
    }

    private static long offset(Delivery delivery){
        return ((Number)delivery.getProperties().getHeaders().get("x-stream-offset")).longValue();
    }
    private static void require(boolean condition,String reason){if(!condition)throw new AssertionError(reason);}
}
