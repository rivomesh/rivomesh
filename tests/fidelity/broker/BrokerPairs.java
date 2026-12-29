import io.github.rivomesh.api.NativeMessage;
import io.github.rivomesh.cdc.*;
import com.rabbitmq.client.*;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.Protocol.Command;
import io.nats.client.*;
import io.nats.client.api.StreamConfiguration;
import io.nats.client.impl.*;
import java.time.*;
import java.util.*;
import java.nio.charset.StandardCharsets;

public class BrokerPairs {
    static byte[] bin={0,-1,3,0};
    static byte[] b(String s){return s.getBytes(StandardCharsets.UTF_8);}
    interface Action {void run() throws Exception;}
    static void reject(Action action)throws Exception{
        try{action.run();throw new AssertionError("expected rejection");}
        catch(IllegalArgumentException expected){}
    }
    static NativeMessage journal(NativeMessage m)throws Exception{
        return OriginalUpgrade.roundTrip(m);
    }
    static void redis(int port)throws Exception{
        try(var db=new Jedis("127.0.0.1",port);var out=new Jedis("127.0.0.1",port)){
            out.select(1);
            var key=b("orders");
            db.sendCommand(Command.XADD,key,b("5-0"),bin,bin,bin,b(""),b(""),bin);
            db.sendCommand(Command.XGROUP,b("CREATE"),key,b("team"),b("0"));
            var original=List.of(bin,bin,bin,b(""),b(""),bin);
            for(int i=0;i<2;i++){
                var reply=(List<?>)db.sendCommand(Command.XREADGROUP,b("GROUP"),b("team"),b("worker"),
                        b("STREAMS"),key,b(i==0?">":"0"));
                var entry=(List<?>)((List<?>)((List<?>)reply.getFirst()).get(1)).getFirst();
                var fields=((List<?>)entry.get(1)).stream().map(byte[].class::cast).toList();
                var message=journal(RedisStreamOriginal.capture("test","orders",new String((byte[])entry.getFirst()),fields));
                reject(()->RedisStreamOriginal.append(out,"other",message));
                var receipt=RedisStreamOriginal.append(out,"orders",message);
                assert receipt.matches(message) && receipt.acknowledgement().equals(i==0?"XADD":"EXISTING_IDENTICAL");
            }
            reject(()->RedisStreamOriginal.append(out,"orders",RedisStreamOriginal.capture("test","orders","5-0",List.of(bin,bin))));
            var entries=(List<?>)out.sendCommand(Command.XRANGE,key,b("-"),b("+"));
            assert entries.size()==1;
            var raw=(List<?>)((List<?>)entries.getFirst()).get(1);
            assert Arrays.deepEquals(raw.toArray(),original.toArray());
            assert (long)db.sendCommand(Command.XACK,key,b("team"),b("5-0"))==1L;
        }
    }
    static void nats(int a,int z)throws Exception{
        try(var input=Nats.connect("nats://127.0.0.1:"+a);var output=Nats.connect("nats://127.0.0.1:"+z)){
            for(var c:List.of(input,output))c.jetStreamManagement().addStream(StreamConfiguration.builder()
                    .name("ORDERS").subjects("orders.new").build());
            var sub=input.jetStream().subscribe("orders.new",PullSubscribeOptions.builder().durable("team").build());
            var consumer=output.jetStream().subscribe("orders.new",PullSubscribeOptions.builder().durable("audit").build());
            input.jetStream().publish(NatsMessage.builder().subject("orders.new")
                    .headers(new Headers().add("Color","red","blue").add("Reply-To","orders.reply")).data(bin).build());
            for(int i=1;i<=2;i++){
                var msg=sub.fetch(1,Duration.ofSeconds(5)).getFirst();
                assert msg.metaData().streamSequence()==1;
                var original=journal(JetStreamOriginal.capture("test",msg));
                reject(()->JetStreamOriginal.project("orders.bad",original));
                var d=original.delivery();
                var dedup=new NativeMessage.Delivery(d.contract(),d.orderScope(),d.transactionScope(),d.ackPoint(),d.replay(),5000L);
                var incompatible=new NativeMessage(1,original.sourceId(),original.cursor(),original.key(),original.payload(),
                        original.headers(),List.of(),null,original.eventTime(),null,dedup);
                reject(()->JetStreamOriginal.project("orders.new",incompatible));
                assert !msg.getReplyTo().equals(JetStreamOriginal.project("orders.new",original).getReplyTo());
                var receipt=JetStreamOriginal.publish(output.jetStream(),"ORDERS","orders.new",original);
                assert receipt.matches(original) && receipt.targetId().equals("ORDERS:"+i);
                var result=consumer.fetch(1,Duration.ofSeconds(5)).getFirst();
                assert result.getSubject().equals("orders.new") && Arrays.equals(bin,result.getData());
                assert result.getHeaders().get("Color").equals(List.of("red","blue"));
                assert result.getHeaders().getFirst("Reply-To").equals("orders.reply");
                assert result.getReplyTo().startsWith("$JS.ACK.") && !result.getReplyTo().equals(msg.getReplyTo());
                assert original.eventTime().equals(msg.metaData().timestamp().toInstant().toString());
                result.ackSync(Duration.ofSeconds(3));
                if(i==1)msg.nak();else msg.ackSync(Duration.ofSeconds(3));
            }
        }
    }
    static com.rabbitmq.client.Connection connect(int port)throws Exception{
        var factory=new ConnectionFactory();
        factory.setHost("127.0.0.1");factory.setPort(port);
        return factory.newConnection();
    }
    static void queue(int a,int z)throws Exception{
        try(var input=connect(a);var output=connect(z);var in=input.createChannel();var out=output.createChannel()){
            for(var ch:List.of(in,out)){
                ch.exchangeDeclare("events","direct");
                ch.queueDeclare("orders",true,false,false,null);
                ch.queueBind("orders","events","new");
            }
            var props=new AMQP.BasicProperties.Builder().messageId("original").replyTo("answers").correlationId("c")
                    .timestamp(new Date(1700000000000L)).priority(3).deliveryMode(2).expiration("120000")
                    .headers(Map.of("typed",123,"binary",bin)).build();
            var end=Instant.now().plusSeconds(120);
            in.basicPublish("events","new",props,bin);
            for(int i=0;i<2;i++){
                var msg=in.basicGet("orders",false);
                assert msg.getEnvelope().isRedeliver()==(i==1);
                reject(()->RabbitQueueOriginal.capture("test","orders",msg,null));
                var original=journal(RabbitQueueOriginal.capture("test","orders",msg,end));
                reject(()->RabbitQueueOriginal.project("orders","events","bad",original,Instant.now()));
                reject(()->RabbitQueueOriginal.project("orders","events","new",original,end));
                assert RabbitQueueOriginal.publish(output,"orders","events","new",original).matches(original);
                var result=out.basicGet("orders",true);
                assert Arrays.equals(result.getBody(),bin);
                var p=result.getProps();
                assert p.getHeaders().get("typed").equals(123) && Arrays.equals((byte[])p.getHeaders().get("binary"),bin);
                assert p.getTimestamp().equals(props.getTimestamp()) && p.getReplyTo().equals("answers");
                assert p.getPriority()==3 && p.getCorrelationId().equals("c") && p.getDeliveryMode()==2;
                assert Long.parseLong(p.getExpiration())<120000;
                if(i==0)in.basicNack(msg.getEnvelope().getDeliveryTag(),false,true);
                else in.basicAck(msg.getEnvelope().getDeliveryTag(),false);
            }
            assert in.basicGet("orders",true)==null;
        }
    }
    public static void main(String[] args)throws Exception{
        int a=Integer.parseInt(args[1]),z=Integer.parseInt(args[2]);
        switch(args[0]){
            case "REDIS_STREAMS" -> redis(a);
            case "NATS_JETSTREAM" -> nats(a,z);
            case "RABBITMQ_QUEUE" -> queue(a,z);
            default -> throw new AssertionError(args[0]);
        }
        System.out.println("PASS "+args[0]+" native readback and redelivery");
    }
}
