package io.github.rivomesh.cdc;

import io.github.rivomesh.api.NativeMessage;
import io.github.rivomesh.api.NativeMessage.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.*;
import org.apache.pulsar.client.api.*;

/** Single non-batched BYTES or UTF-8 record. Schema IDs are local to their registry. */
public final class PulsarOriginal {
    private PulsarOriginal(){}
    public record Binding(String sourceId,String sourceDefinition,String targetId,String targetDefinition) {
        public Binding {
            if(sourceId==null||sourceId.isBlank()||targetId==null||targetId.isBlank()
                    ||!("STRING".equals(sourceDefinition)||"BYTES".equals(sourceDefinition))
                    ||!sourceDefinition.equals(targetDefinition))throw invalid("SCHEMA_CONFLICT");
        }
    }
    private static IllegalArgumentException invalid(String code){return new IllegalArgumentException("PULSAR_"+code);}
    public static NativeMessage capture(Message<?> record,int partition,String schema){
        if(!(record.getMessageId() instanceof MessageIdAdv id)||id.getBatchIndex()>=0)
            throw invalid("BATCH_INDEX");
        if(partition!=Math.max(0,id.getPartitionIndex()))throw invalid("PARTITION_MISMATCH");
        if(record.getSchemaVersion()!=null && record.getSchemaVersion().length>0 && (schema==null||schema.isBlank()))
            throw invalid("SCHEMA_UNKNOWN");
        if(record.hasOrderingKey()||!(record instanceof org.apache.pulsar.client.impl.MessageImpl<?> raw)||raw.getMessageBuilder().hasDeliverAtTime()||record.getEventTime()<=0)throw invalid("DELIVERY_UNREPRESENTABLE");
        var props=new TreeMap<>(record.getProperties()).entrySet().stream()
            .map(e->new Attribute(e.getKey(),"utf8",Octets.of(e.getValue().getBytes(StandardCharsets.UTF_8)))).toList();
        return new NativeMessage(1,record.getTopicName(),Base64.getEncoder().encodeToString(record.getMessageId().toByteArray()),
            record.hasKey()?Octets.of(record.getKeyBytes()):null,record.getValue()==null?null:Octets.of(record.getData()),
            List.of(),props,schema,Instant.ofEpochMilli(record.getEventTime()).toString(),null,
            new Delivery(Contract.NATIVE,"partition:"+partition,"record","broker","at-least-once",null));
    }
    public static NativeMessage rebind(NativeMessage m,Binding binding){
        if(!binding.sourceId.equals(m.schemaRef()))throw invalid("SCHEMA_UNKNOWN");
        if("STRING".equals(binding.sourceDefinition)&&m.payload()!=null)text(m.payload());
        return new NativeMessage(1,m.sourceId(),m.cursor(),m.key(),m.payload(),m.headers(),m.properties(),
            binding.targetId,m.eventTime(),m.expiresAt(),m.delivery());
    }
    private static String text(Octets value){
        if(value==null)throw invalid("NULL_PROPERTY");
        try{return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(value.bytes())).toString();}
        catch(java.nio.charset.CharacterCodingException invalid){throw invalid("UTF8_REQUIRED");}
    }
    public static Map<String,String> properties(NativeMessage m,int partition){
        if(!m.delivery().orderScope().equals("partition:"+partition)||partition<0)throw invalid("PARTITION_MISMATCH");
        if(m.expiresAt()!=null||m.eventTime()==null||Instant.parse(m.eventTime()).getNano()%1000000!=0
            ||Instant.parse(m.eventTime()).toEpochMilli()<=0)throw invalid("TIME_UNREPRESENTABLE");
        var props=new TreeMap<String,String>();
        for(var h:java.util.stream.Stream.concat(m.headers().stream(),m.properties().stream()).toList()){
            if(!Set.of("bytes","utf8").contains(h.nativeType())||props.putIfAbsent(h.name(),text(h.value()))!=null)
                throw invalid("HEADER_COLLISION");
        }
        return props;
    }
    public static <T> Receipt publish(Producer<T> producer,NativeMessage m,int partition,String targetSchema,Schema<T> schema)
            throws Exception {
        if(!Objects.equals(targetSchema,m.schemaRef()) || schema!=Schema.BYTES && schema!=Schema.STRING
            || schema==Schema.STRING && targetSchema==null)throw invalid("SCHEMA_UNKNOWN");
        // A partitioned producer can route by key, which would silently change the order scope.
        String topic=producer.getTopic();
        if(producer.getNumOfPartitions()>1 || (topic.matches(".*-partition-[0-9]+")
            ? !topic.endsWith("-partition-"+partition) : partition!=0))throw invalid("PARTITION_MISMATCH");
        var props=properties(m,partition);
        if(schema==Schema.STRING&&m.payload()!=null)text(m.payload());
        var out=producer.newMessage().properties(props).eventTime(Instant.parse(m.eventTime()).toEpochMilli());
        if(m.key()!=null)out.keyBytes(m.key().bytes());
        var id=out.value(m.tombstone()?null:schema.decode(m.payload().bytes())).send();
        return new Receipt(m.sourceId(),m.cursor(),producer.getTopic(),Base64.getEncoder().encodeToString(id.toByteArray()));
    }
}
