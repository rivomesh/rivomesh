package io.github.rivomesh.transport.classic;

import io.github.rivomesh.api.NativeMessage;
import io.github.rivomesh.api.NativeMessage.*;
import javax.jms.*;
import java.util.ArrayList;
import java.util.List;
import java.time.Instant;
import java.nio.charset.StandardCharsets;

/** OpenWire queues, JMS text and bytes only. Never request a deserialized object body. */
public final class ClassicOriginal {
    private ClassicOriginal(){}
    private static void require(boolean valid){
        if(!valid)throw new IllegalArgumentException("CLASSIC_ORIGINAL_UNREPRESENTABLE");
    }
    private static Octets encode(String s){
        if(s==null)return null;
        require(StandardCharsets.UTF_8.newEncoder().canEncode(s));
        return Octets.of(s.getBytes(StandardCharsets.UTF_8));
    }
    private static String decode(Octets o){
        if(o==null)return null;
        var value=new String(o.bytes(),StandardCharsets.UTF_8);
        require(encode(value).equals(o));
        return value;
    }
    private static Delivery delivery(String queue){
        return new Delivery(Contract.NATIVE,"classic:"+queue,"session","COMMIT_AFTER_TARGET","AT_LEAST_ONCE",null);
    }
    private static Object typed(Attribute a){
        String v=decode(a.value());
        require(v!=null);
        return switch(a.nativeType()){
            case "String" -> v;
            case "Integer" -> Integer.valueOf(v);
            case "Long" -> Long.valueOf(v);
            case "Byte" -> Byte.valueOf(v);
            case "Short" -> Short.valueOf(v);
            case "Boolean" -> {require(v.equals("true")||v.equals("false"));yield Boolean.valueOf(v);}
            default -> throw new IllegalArgumentException("CLASSIC_PROPERTY_TYPE");
        };
    }
    public static NativeMessage capture(String instance,String queue,Message m)throws JMSException{
        require(m instanceof TextMessage || m instanceof BytesMessage);
        require(!queue.isBlank() && m.getJMSDestination() instanceof Queue q && queue.equals(q.getQueueName())
                && m.getJMSReplyTo()==null && m.getJMSType()==null);
        Octets payload;
        if(m instanceof TextMessage text){
            payload=encode(text.getText());require(payload!=null);
        }else{
            var body=(BytesMessage)m;
            body.reset();
            var data=new byte[Math.toIntExact(body.getBodyLength())];
            require(data.length==0 || body.readBytes(data)==data.length);
            body.reset();
            payload=Octets.of(data);
        }
        var attrs=new ArrayList<Attribute>();
        var names=m.getPropertyNames();
        while(names.hasMoreElements()){
            var name=(String)names.nextElement();
            if(name.equals("JMSXDeliveryCount"))continue;
            Object value=m.getObjectProperty(name);
            require(value!=null && !name.startsWith("JMS"));
            var a=new Attribute(name,value.getClass().getSimpleName(),encode(value.toString()));
            require(typed(a).equals(value));
            attrs.add(a);
        }
        var meta=List.of(new Attribute("body",m instanceof TextMessage?"text":"bytes",null),
                new Attribute("delivery","mode-priority",Octets.of(new byte[]{(byte)m.getJMSDeliveryMode(),(byte)m.getJMSPriority()})));
        return new NativeMessage(1,instance,m.getJMSMessageID(),encode(m.getJMSCorrelationID()),payload,meta,attrs,null,
                Instant.ofEpochMilli(m.getJMSTimestamp()).toString(),m.getJMSExpiration()==0?null:
                Instant.ofEpochMilli(m.getJMSExpiration()).toString(),delivery(queue));
    }
    /** The caller commits the destination session before it acknowledges the input. */
    public static String send(Session session,String queue,NativeMessage m)throws JMSException{
        require(!queue.isBlank() && delivery(queue).equals(m.delivery()) && m.schemaRef()==null && !m.tombstone()
                && m.headers().size()==2 && m.eventTime()!=null && session.getTransacted());
        var type=m.headers().getFirst();
        require(type.name().equals("body") && type.value()==null);
        Message out=switch(type.nativeType()){
            case "text" -> session.createTextMessage(decode(m.payload()));
            case "bytes" -> {var body=session.createBytesMessage();body.writeBytes(m.payload().bytes());yield body;}
            default -> throw new IllegalArgumentException("CLASSIC_BODY_TYPE");
        };
        var flags=m.headers().getLast();
        require(flags.name().equals("delivery") && flags.nativeType().equals("mode-priority") && flags.value()!=null);
        byte[] options=flags.value().bytes();
        require(options.length==2 && (options[0]==1 || options[0]==2) && options[1]>=0 && options[1]<=9);
        out.setJMSCorrelationID(decode(m.key()));
        for(var a:m.properties()){
            require(!a.name().startsWith("JMS") && !out.propertyExists(a.name()));
            out.setObjectProperty(a.name(),typed(a));
        }
        var producer=session.createProducer(session.createQueue(queue));
        try{
            long ttl=m.expiresAt()==null?0:Instant.parse(m.expiresAt()).toEpochMilli()-System.currentTimeMillis();
            require(m.expiresAt()==null || ttl>0);
            producer.send(out,options[0],options[1],ttl);
            return out.getJMSMessageID();
        }finally{producer.close();}
    }
}
