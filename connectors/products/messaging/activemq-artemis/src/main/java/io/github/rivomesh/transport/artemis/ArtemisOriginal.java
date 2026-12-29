package io.github.rivomesh.transport.artemis;

import io.github.rivomesh.api.NativeMessage;
import io.github.rivomesh.api.NativeMessage.*;
import org.apache.activemq.artemis.api.core.*;
import org.apache.activemq.artemis.api.core.client.*;
import java.time.Instant;
import java.util.*;
import java.nio.charset.StandardCharsets;

/** Only a native CORE bytes message with explicit routing. No AMQP conversion. */
public final class ArtemisOriginal {
    private ArtemisOriginal(){}
    private static void require(boolean ok){
        if(!ok)throw new IllegalArgumentException("ARTEMIS_ORIGINAL_UNREPRESENTABLE");
    }
    private static Delivery delivery(String address,RoutingType routing){
        require(!address.isBlank() && routing!=null);
        return new Delivery(Contract.NATIVE,"artemis:"+routing+":"+address,"session",
                "COMMIT_AFTER_TARGET","AT_LEAST_ONCE",null);
    }
    private static Attribute property(String name,Object value){
        if(value instanceof byte[] bytes)return new Attribute(name,"binary",Octets.of(bytes));
        require(value instanceof String || value instanceof SimpleString || value instanceof Integer
                || value instanceof Long || value instanceof Boolean || value instanceof Short || value instanceof Byte);
        return new Attribute(name,value.getClass().getSimpleName(),Octets.of(value.toString().getBytes(StandardCharsets.UTF_8)));
    }
    private static Object decode(Attribute a){
        require(a.value()!=null);
        var text=new String(a.value().bytes(),StandardCharsets.UTF_8);
        Object value=switch(a.nativeType()){
            case "binary" -> a.value().bytes();
            case "String" -> text;
            case "SimpleString" -> SimpleString.toSimpleString(text);
            case "Integer" -> Integer.valueOf(text);
            case "Long" -> Long.valueOf(text);
            case "Boolean" -> Boolean.valueOf(text);
            case "Short" -> Short.valueOf(text);
            case "Byte" -> Byte.valueOf(text);
            default -> throw new IllegalArgumentException("ARTEMIS_PROPERTY_TYPE");
        };
        require(property(a.name(),value).equals(a));
        return value;
    }
    public static NativeMessage capture(String instance,ClientMessage msg){
        require(msg.getType()==Message.BYTES_TYPE && !msg.isLargeMessage() && msg.getAddress()!=null);
        var data=msg.getBodyBuffer();
        var bytes=new byte[data.readableBytes()];
        data.getBytes(data.readerIndex(),bytes);
        var attrs=new ArrayList<Attribute>();
        for(var key:msg.getPropertyNames()){
            if(key.equals(Message.HDR_ROUTING_TYPE))continue;
            require(!key.toString().startsWith("_AMQ"));
            attrs.add(property(key.toString(),msg.getObjectProperty(key)));
        }
        var flags=new Attribute("delivery","durable-priority",Octets.of(new byte[]{(byte)(msg.isDurable()?1:0),msg.getPriority()}));
        return new NativeMessage(1,instance,Long.toString(msg.getMessageID()),null,Octets.of(bytes),List.of(flags),attrs,null,
                Instant.ofEpochMilli(msg.getTimestamp()).toString(),msg.getExpiration()==0?null:Instant.ofEpochMilli(msg.getExpiration()).toString(),
                delivery(msg.getAddress(),msg.getRoutingType()));
    }
    public static ClientMessage project(ClientSession session,String address,RoutingType routing,NativeMessage m,Instant now)throws Exception{
        require(delivery(address,routing).equals(m.delivery()) && !m.tombstone() && m.key()==null && m.schemaRef()==null
                && !m.expiredAt(now) && m.eventTime()!=null && m.headers().size()==1);
        var flags=m.headers().getFirst();
        require(flags.name().equals("delivery") && flags.nativeType().equals("durable-priority") && flags.value()!=null);
        var b=flags.value().bytes();
        require(b.length==2 && (b[0]==1 || b[0]==0) && b[1]>=0 && b[1]<=9);
        var out=session.createMessage(Message.BYTES_TYPE,b[0]==1,m.expiresAt()==null?0:Instant.parse(m.expiresAt()).toEpochMilli(),
                Instant.parse(m.eventTime()).toEpochMilli(),b[1]);
        out.setAddress(address);out.setRoutingType(routing);
        for(var a:m.properties()){
            require(!a.name().startsWith("_AMQ") && !out.containsProperty(a.name()));
            out.putObjectProperty(a.name(),decode(a));
        }
        out.getBodyBuffer().writeBytes(m.payload().bytes());
        return out;
    }
}
