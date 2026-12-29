package io.github.rivomesh.cdc;

import io.github.rivomesh.api.NativeMessage;
import io.github.rivomesh.api.NativeMessage.*;
import java.time.Instant;
import java.util.*;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;

/** Partition-preserving RAW projection. The source offset stays in the receipt. */
public final class KafkaOriginal {
    private KafkaOriginal(){}
    private static Octets raw(byte[] data){return data==null?null:Octets.of(data);}
    private static byte[] bytes(Octets data){return data==null?null:data.bytes();}
    public static NativeMessage capture(String cluster,ConsumerRecord<byte[],byte[]> record){
        if(record.timestampType()!=TimestampType.CREATE_TIME)throw new IllegalArgumentException("KAFKA_CREATE_TIME_REQUIRED");
        var attributes=new ArrayList<Attribute>();
        for(var h:record.headers())attributes.add(new Attribute(h.key(),"bytes",raw(h.value())));
        return new NativeMessage(1,cluster+"/"+record.topic(),record.partition()+":"+record.offset(),
            raw(record.key()),raw(record.value()),attributes,List.of(),null,
            Instant.ofEpochMilli(record.timestamp()).toString(),null,
            new Delivery(Contract.RAW,"partition:"+record.partition(),"record","broker","at-least-once",null));
    }

    public static ProducerRecord<byte[],byte[]> project(NativeMessage message,String topic,int partitions,int targetCount){
        if(partitions<1 || partitions!=targetCount)throw new IllegalArgumentException("KAFKA_PARTITION_MISMATCH");
        String order=message.delivery().orderScope();
        if(!order.matches("partition:[0-9]+"))throw new IllegalArgumentException("KAFKA_ORDER_SCOPE");
        int p=Integer.parseInt(order.substring(10));
        if(p>=partitions)throw new IllegalArgumentException("KAFKA_PARTITION_MISMATCH");
        if(message.expiresAt()!=null || message.eventTime()==null)
            throw new IllegalArgumentException("KAFKA_TIME_UNREPRESENTABLE");
        Instant time=Instant.parse(message.eventTime());
        if(time.getNano()%1000000!=0)throw new IllegalArgumentException("KAFKA_TIMESTAMP_PRECISION");
        if(message.schemaRef()!=null)throw new IllegalArgumentException("KAFKA_SCHEMA_BINDING_REQUIRED");
        var headers=new RecordHeaders();
        for(var h:message.headers()){
            if(!"bytes".equals(h.nativeType()))throw new IllegalArgumentException("KAFKA_HEADER_TYPE");
            headers.add(h.name(),bytes(h.value()));
        }
        for(var prop:message.properties()){
            if(!"utf8".equals(prop.nativeType())||prop.value()==null)
                throw new IllegalArgumentException("KAFKA_PROPERTY_TYPE");
            headers.add(prop.name(),prop.value().bytes());
        }
        return new ProducerRecord<>(topic,p,time.toEpochMilli(),bytes(message.key()),bytes(message.payload()),headers);
    }

    private static final String SCHEMA="rm.schema.ref";
    /** Explicit schema-aware mapping. The caller resolves the destination registry ID first. */
    public static NativeMessage schemaHeaders(NativeMessage bound){
        if(bound.schemaRef()==null||bound.schemaRef().isBlank()
            ||java.util.stream.Stream.concat(bound.headers().stream(),bound.properties().stream()).anyMatch(h->SCHEMA.equals(h.name())))
            throw new IllegalArgumentException("KAFKA_SCHEMA_HEADER_CONFLICT");
        var headers=new ArrayList<>(bound.headers());
        headers.add(new Attribute(SCHEMA,"bytes",Octets.of(bound.schemaRef().getBytes(java.nio.charset.StandardCharsets.UTF_8))));
        return new NativeMessage(1,bound.sourceId(),bound.cursor(),bound.key(),bound.payload(),headers,bound.properties(),
            null,bound.eventTime(),bound.expiresAt(),bound.delivery());
    }
    public static NativeMessage resolveHeader(NativeMessage m,String expected){
        var headers=new ArrayList<>(m.headers());
        var matching=headers.stream().filter(h->SCHEMA.equals(h.name())).toList();
        if(m.schemaRef()!=null||matching.size()!=1||expected==null||expected.isBlank()
                ||!Octets.of(expected.getBytes(java.nio.charset.StandardCharsets.UTF_8)).equals(matching.getFirst().value()))
            throw new IllegalArgumentException("KAFKA_SCHEMA_UNKNOWN");
        headers.remove(matching.getFirst());
        return new NativeMessage(1,m.sourceId(),m.cursor(),m.key(),m.payload(),headers,m.properties(),
            expected,m.eventTime(),m.expiresAt(),m.delivery());
    }

    public static Receipt publish(Producer<byte[],byte[]> producer,NativeMessage m,String topic,int partitions)throws Exception{
        var row=project(m,topic,partitions,producer.partitionsFor(topic).size());
        var result=producer.send(row).get(30,java.util.concurrent.TimeUnit.SECONDS);
        if(!result.hasOffset()||result.timestamp()!=row.timestamp())throw new IllegalStateException("KAFKA_RECEIPT_INVALID");
        return new Receipt(m.sourceId(),m.cursor(),topic,result.partition()+":"+result.offset());
    }
}
