package io.github.rivomesh.cdc;

import io.github.rivomesh.api.NativeMessage;
import io.github.rivomesh.api.NativeMessage.*;
import io.nats.client.*;
import io.nats.client.impl.Headers;
import io.nats.client.impl.NatsMessage;
import java.nio.charset.StandardCharsets;
import java.util.*;

/** Plain JetStream publications. Delivery reply subjects belong to the source consumer. */
public final class JetStreamOriginal {
    private JetStreamOriginal(){}
    private static Delivery delivery(String subject){
        return new Delivery(Contract.NATIVE,"jetstream:"+subject,"message","ACK_AFTER_PUBACK","AT_LEAST_ONCE",null);
    }
    private static void require(boolean valid){
        if(!valid)throw new IllegalArgumentException("JETSTREAM_ORIGINAL_UNREPRESENTABLE");
    }
    private static Octets text(String value){return Octets.of(value.getBytes(StandardCharsets.UTF_8));}
    private static void validate(String name,String value){
        require(!name.toLowerCase(Locale.ROOT).startsWith("nats-") && name.matches("[!-9;-~]+")
                && value.matches("[ -~]*") && value.equals(value.strip()));
    }
    public static NativeMessage capture(String instance,Message message){
        // A push/pull ACK inbox is not a business reply address.
        require(message.getReplyTo()!=null && message.getReplyTo().startsWith("$JS.ACK."));
        var meta=message.metaData();
        var headers=new ArrayList<Attribute>();
        if(message.getHeaders()!=null)for(var entry:message.getHeaders().entrySet())
            for(var v:entry.getValue()){
                validate(entry.getKey(),v);
                headers.add(new Attribute(entry.getKey(),"ascii",text(v)));
            }
        return new NativeMessage(1,instance,meta.getStream()+":"+meta.streamSequence(),text(message.getSubject()),
                Octets.of(message.getData()),headers,List.of(),null,meta.timestamp().toInstant().toString(),
                null,delivery(message.getSubject()));
    }
    public static Message project(String subject,NativeMessage original){
        require(!subject.isBlank() && delivery(subject).equals(original.delivery()) && text(subject).equals(original.key())
                && !original.tombstone() && original.eventTime()!=null && original.expiresAt()==null
                && original.properties().isEmpty() && original.schemaRef()==null);
        var headers=new Headers();
        for(var h:original.headers()){
            require(h.nativeType().equals("ascii") && h.value()!=null);
            String value=new String(h.value().bytes(),StandardCharsets.UTF_8);
            validate(h.name(),value);
            headers.add(h.name(),value);
        }
        return NatsMessage.builder().subject(subject).headers(headers).data(original.payload().bytes()).build();
    }
    public static Receipt publish(JetStream js,String stream,String subject,NativeMessage original)throws Exception{
        require(!stream.isBlank());
        var ack=js.publish(project(subject,original),PublishOptions.builder().expectedStream(stream).build());
        require(stream.equals(ack.getStream()) && !ack.isDuplicate());
        return new Receipt(original.sourceId(),original.cursor(),stream+":"+ack.getSeqno(),"PUBACK");
    }
}
