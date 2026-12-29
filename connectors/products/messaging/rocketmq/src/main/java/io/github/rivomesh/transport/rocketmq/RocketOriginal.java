package io.github.rivomesh.transport.rocketmq;

import io.github.rivomesh.api.NativeMessage;
import io.github.rivomesh.api.NativeMessage.*;
import org.apache.rocketmq.common.message.*;
import java.time.Instant;
import java.util.*;
import java.nio.charset.StandardCharsets;

/** Pull only visible records. A consumed delayed record must not incur its delay twice. */
public final class RocketOriginal {
    private RocketOriginal(){}
    private static void require(boolean ok){
        if(!ok)throw new IllegalArgumentException("ROCKET_ORIGINAL_UNREPRESENTABLE");
    }
    private static Delivery delivery(String topic,int queue){
        require(!topic.isBlank() && queue>=0);
        return new Delivery(Contract.NATIVE,"rocket:"+topic+":"+queue,"record","OFFSET_AFTER_SEND_OK","AT_LEAST_ONCE",null);
    }
    private static Octets encode(String s){return s==null?null:Octets.of(s.getBytes(StandardCharsets.UTF_8));}
    private static String decode(Octets bytes){
        if(bytes==null)return null;
        String v=new String(bytes.bytes(),StandardCharsets.UTF_8);
        require(bytes.equals(encode(v)) && v.indexOf(1)<0 && v.indexOf(2)<0);
        return v;
    }
    public static NativeMessage capture(String brokerInstance,MessageExt msg){
        require(msg.getQueueOffset()>=0 && msg.getBornTimestamp()>0 && msg.getStoreTimestamp()>0
                && !msg.getTopic().startsWith("SCHEDULE_") && !msg.getTopic().startsWith("rmq_sys_")
                && !msg.getTopic().startsWith("RMQ_SYS_") && !msg.hasProperty(MessageConst.PROPERTY_TRANSACTION_PREPARED));
        var attributes=new ArrayList<Attribute>();
        for(var e:msg.getProperties().entrySet())
            if(!MessageConst.STRING_HASH_SET.contains(e.getKey()))
                attributes.add(new Attribute(e.getKey(),"utf8",encode(e.getValue())));
        var meta=List.of(new Attribute("tags","utf8",encode(msg.getTags())),
                new Attribute("flag","int",encode(Integer.toString(msg.getFlag()))),
                new Attribute("visible","store-ms",encode(Long.toString(msg.getStoreTimestamp()))),
                new Attribute("delay","level",encode(Integer.toString(msg.getDelayTimeLevel()))));
        return new NativeMessage(1,brokerInstance,Long.toString(msg.getQueueOffset()),encode(msg.getKeys()),
                Octets.of(msg.getBody()),meta,attributes,null,Instant.ofEpochMilli(msg.getBornTimestamp()).toString(),
                null,delivery(msg.getTopic(),msg.getQueueId()));
    }
    private static String field(NativeMessage m,int index,String name,String type){
        var a=m.headers().get(index);
        require(a.name().equals(name) && a.nativeType().equals(type));
        return decode(a.value());
    }
    public static Message project(String sourceTopic,MessageQueue target,long expectedOffset,NativeMessage m,Instant now){
        require(!target.getTopic().isBlank() && m.delivery().equals(delivery(sourceTopic,target.getQueueId())) && !m.tombstone()
                && m.cursor().equals(Long.toString(expectedOffset)) && m.headers().size()==4 && m.schemaRef()==null
                && m.expiresAt()==null && m.eventTime()!=null);
        long visible=Long.parseLong(field(m,2,"visible","store-ms"));
        require(visible>0 && now.toEpochMilli()>=visible && Integer.parseInt(field(m,3,"delay","level"))>=0);
        var out=new Message(target.getTopic(),m.payload().bytes());
        var tags=field(m,0,"tags","utf8");
        if(tags!=null)out.setTags(tags);
        if(m.key()!=null)out.setKeys(decode(m.key()));
        out.setFlag(Integer.parseInt(field(m,1,"flag","int")));
        for(var a:m.properties()){
            require(a.nativeType().equals("utf8") && a.value()!=null && !out.hasProperty(a.name())
                    && !MessageConst.STRING_HASH_SET.contains(a.name()) && a.name().indexOf(1)<0 && a.name().indexOf(2)<0);
            out.putUserProperty(a.name(),decode(a.value()));
        }
        return out;
    }
}
