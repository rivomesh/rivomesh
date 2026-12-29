package io.github.rivomesh.cdc;

import io.github.rivomesh.api.NativeMessage;
import io.github.rivomesh.api.NativeMessage.*;
import org.eclipse.paho.mqttv5.common.*;
import org.eclipse.paho.mqttv5.common.packet.MqttProperties;
import java.io.*;
import java.time.*;
import java.util.*;
import java.nio.charset.StandardCharsets;

/** MQTT 5 QoS 1. Subscribe with retain-as-published. Never reuse session packet IDs. */
public final class EmqxOriginal {
    private EmqxOriginal(){}
    private static void require(boolean valid){
        if(!valid)throw new IllegalArgumentException("MQTT_ORIGINAL_UNREPRESENTABLE");
    }
    public static NativeMessage capture(String instance,String event,String topic,MqttMessage msg,Instant received)throws MqttException{
        var props=msg.getProperties();
        require(msg.getQos()==1 && props!=null && !topic.isBlank() && props.getTopicAlias()==null
                && (props.getSubscriptionIdentifiers()==null || props.getSubscriptionIdentifiers().isEmpty()));
        var ttl=props.getMessageExpiryInterval();
        var attrs=List.of(new Attribute("retain","boolean",Octets.of(new byte[]{(byte)(msg.isRetained()?1:0)})),
                new Attribute("publish","mqtt5",Octets.of(props.encodeProperties())));
        return new NativeMessage(1,instance,event,Octets.of(topic.getBytes(StandardCharsets.UTF_8)),Octets.of(msg.getPayload()),
                List.of(),attrs,null,received.toString(),ttl==null?null:received.plusSeconds(ttl).toString(),
                new Delivery(Contract.NATIVE,"mqtt:"+topic,"qos1","PUBACK_AFTER_TARGET","AT_LEAST_ONCE",null));
    }
    public static MqttMessage project(String topic,NativeMessage m,Instant now)throws IOException,MqttException{
        require(!m.tombstone() && m.eventTime()!=null && m.properties().size()==2
                && m.properties().stream().allMatch(a->a.value()!=null));
        var props=new MqttProperties(new Byte[]{MqttProperties.PAYLOAD_FORMAT_INDICATOR_IDENTIFIER,
                MqttProperties.MESSAGE_EXPIRY_INTERVAL_IDENTIFIER,MqttProperties.CONTENT_TYPE_IDENTIFIER,
                MqttProperties.RESPONSE_TOPIC_IDENTIFIER,MqttProperties.CORRELATION_DATA_IDENTIFIER,
                MqttProperties.USER_DEFINED_PAIR_IDENTIFIER});
        var in=new DataInputStream(new ByteArrayInputStream(m.properties().getLast().value().bytes()));
        props.decodeProperties(in);
        require(in.available()==0);
        boolean retain=Arrays.equals(m.properties().getFirst().value().bytes(),new byte[]{1});
        var msg=new MqttMessage(m.payload().bytes(),1,retain,props);
        var received=Instant.parse(m.eventTime());
        require(!now.isBefore(received) && capture(m.sourceId(),m.cursor(),topic,msg,received).equals(m));
        if(m.expiresAt()!=null){
            long remaining=Duration.between(now,Instant.parse(m.expiresAt())).getSeconds();
            require(remaining>0);
            props.setMessageExpiryInterval(remaining);
        }
        return msg;
    }
}
