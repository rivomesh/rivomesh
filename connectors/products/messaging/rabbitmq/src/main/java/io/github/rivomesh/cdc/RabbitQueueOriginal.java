package io.github.rivomesh.cdc;

import com.rabbitmq.client.*;
import io.github.rivomesh.api.NativeMessage.Delivery;
import io.github.rivomesh.api.NativeMessage;
import io.github.rivomesh.api.NativeMessage.*;
import java.io.*;
import java.time.*;
import java.util.*;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicBoolean;

/** Keep the AMQP content header in its wire representation, including typed field tables. */
public final class RabbitQueueOriginal {
    private RabbitQueueOriginal(){}
    private static Delivery delivery(String queue){
        return new Delivery(Contract.NATIVE,"amqp:"+queue,"message","ACK_AFTER_CONFIRM","AT_LEAST_ONCE",null);
    }
    private static Octets text(String value){return Octets.of(value.getBytes(StandardCharsets.UTF_8));}
    private static void require(boolean valid){
        if(!valid)throw new IllegalArgumentException("AMQP_ORIGINAL_UNREPRESENTABLE");
    }
    /** An input TTL alone cannot tell us when the broker enqueued this message. */
    public static NativeMessage capture(String instance,String queue,GetResponse response,Instant deadline)throws IOException{
        var p=response.getProps();
        var envelope=response.getEnvelope();
        require(!queue.isBlank() && p.getMessageId()!=null && !p.getMessageId().isBlank()
                && (p.getExpiration()==null)==(deadline==null));
        var frame=p.toFrame(1,response.getBody().length).getPayload();
        return new NativeMessage(1,instance,p.getMessageId(),text(envelope.getRoutingKey()),Octets.of(response.getBody()),
                List.of(),List.of(new Attribute("exchange","shortstr",text(envelope.getExchange())),
                new Attribute("basic","amqp091",Octets.of(frame))),null,
                p.getTimestamp()==null?null:p.getTimestamp().toInstant().toString(),
                deadline==null?null:deadline.toString(),delivery(queue));
    }
    public static AMQP.BasicProperties project(String queue,String exchange,String routing,NativeMessage m,Instant now)throws IOException{
        require(!queue.isBlank() && delivery(queue).equals(m.delivery()) && text(routing).equals(m.key())
                && !m.tombstone() && m.headers().isEmpty() && m.schemaRef()==null && m.properties().size()==2
                && m.properties().getFirst().equals(new Attribute("exchange","shortstr",text(exchange))));
        var header=m.properties().getLast();
        require(header.name().equals("basic") && header.nativeType().equals("amqp091") && header.value()!=null);
        var in=new DataInputStream(new ByteArrayInputStream(header.value().bytes()));
        require(in.readUnsignedShort()==60);
        var p=new AMQP.BasicProperties(in);
        require(in.available()==0 && p.getBodySize()==m.payload().bytes().length && m.cursor().equals(p.getMessageId())
                && Objects.equals(m.eventTime(),p.getTimestamp()==null?null:p.getTimestamp().toInstant().toString())
                && (p.getExpiration()==null)==(m.expiresAt()==null));
        if(m.expiresAt()==null)return p;
        long remaining=Duration.between(now,Instant.parse(m.expiresAt())).toMillis();
        require(remaining>0 && remaining<=Long.parseLong(p.getExpiration()));
        return p.builder().expiration(Long.toString(remaining)).build();
    }
    public static Receipt publish(Connection connection,String queue,String exchange,String routing,NativeMessage m)throws Exception{
        try(var ch=connection.createChannel()){
            ch.confirmSelect();
            var returned=new AtomicBoolean();
            ch.addReturnListener((ReturnCallback)r->returned.set(true));
            var props=project(queue,exchange,routing,m,Instant.now());
            ch.basicPublish(exchange,routing,true,props,m.payload().bytes());
            ch.waitForConfirmsOrDie(10000);
            if(returned.get())throw new IOException("AMQP_UNROUTABLE");
            return new Receipt(m.sourceId(),m.cursor(),exchange+"/"+routing+"/"+props.getMessageId(),"CONFIRM");
        }
    }
}
