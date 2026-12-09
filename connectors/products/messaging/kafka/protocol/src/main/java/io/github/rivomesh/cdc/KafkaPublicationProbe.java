package io.github.rivomesh.cdc;

import io.github.rivomesh.api.MessagePublicationReview.Cut;
import io.github.rivomesh.api.MessagePublicationReview.Destination;
import io.github.rivomesh.api.MessagePublicationReview.Proof;
import io.github.rivomesh.api.MessagePublicationReview.Receipt;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectReader;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.header.Header;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Reviews a bounded and unchanged native Kafka partition without accessing the task journal. */
final class KafkaPublicationProbe {
    private record Broker(String clusterId,Uuid topicId){}

    private KafkaPublicationProbe() {}

    private static final int MAXIMUM_OFFSETS=512;
    private static final Duration NATIVE_LIMIT=Duration.ofSeconds(10);
    private static final Duration CLOSE_LIMIT=Duration.ofMillis(200);
    private static final Set<String> EVENT_KINDS=Set.of("SCHEMA","SNAPSHOT_BEGIN","SNAPSHOT_ROW","SNAPSHOT_END","ROW","BEGIN","COMMIT");
    private static final ObjectReader ENVELOPE=Codec.JSON.readerFor(MessageEvent.class)
            .with(JsonParser.Feature.STRICT_DUPLICATE_DETECTION).with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    static Proof nativeProof(KafkaMessagePublisher.Settings target, Set<String> namespaces, String pipeline, Cut cut)throws Exception{
        long until=System.nanoTime()+NATIVE_LIMIT.toNanos();
        Properties properties=KafkaMessagePublisher.connectionProperties(target);
        properties.setProperty("key.deserializer","org.apache.kafka.common.serialization.StringDeserializer");
        properties.setProperty("value.deserializer","org.apache.kafka.common.serialization.ByteArrayDeserializer");
        properties.setProperty("enable.auto.commit","false");
        properties.setProperty("allow.auto.create.topics","false");
        properties.setProperty("auto.offset.reset","none");
        properties.setProperty("isolation.level","read_committed");
        properties.setProperty("max.poll.records","16");
        String fetchLimit=Integer.toString(target.maxMessageBytes()+4096);
        properties.setProperty("max.partition.fetch.bytes",fetchLimit);
        properties.setProperty("fetch.max.bytes",fetchLimit);
        Map<String,Receipt> receipts=new TreeMap<>();
        try{
            Admin admin=Admin.create(properties);
            try{
                Broker broker=broker(admin,target,until);
                if(!Codec.sha256("KAFKA:"+broker.clusterId()).equals(cut.clusterHash()))
                    throw rejected("KAFKA_RECOVERY_CLUSTER_CHANGED");
                KafkaConsumer<String,byte[]> consumer=new KafkaConsumer<>(properties);
                try{
                    TopicPartition partition=new TopicPartition(target.topic(),0);
                    Set<TopicPartition> partitions=Collections.singleton(partition);
                    consumer.assign(partitions);
                    long begin=consumer.beginningOffsets(partitions,remaining(until)).get(partition);
                    long end=consumer.endOffsets(partitions,remaining(until)).get(partition);
                    if(end<=begin)throw rejected("KAFKA_RECOVERY_PRECEDING_RECEIPT_UNAVAILABLE");
                    consumer.seek(partition,Math.max(begin,end-MAXIMUM_OFFSETS));
                    while(consumer.position(partition,remaining(until))<end){
                        Duration timeout=remaining(until);
                        for(ConsumerRecord<String,byte[]> record:consumer.poll(Duration.ofMillis(Math.min(250,timeout.toMillis()))))
                            if(record.offset()<end)inspectRecord(target,pipeline,cut,namespaces,receipts,record);
                    }
                    if(consumer.beginningOffsets(partitions,remaining(until)).get(partition)!=begin
                            ||consumer.endOffsets(partitions,remaining(until)).get(partition)!=end
                            ||!broker.equals(broker(admin,target,until)))throw rejected("KAFKA_RECOVERY_NATIVE_VIEW_CHANGED");
                    if(!namespaces.equals(receipts.keySet()))throw rejected("KAFKA_RECOVERY_PRECEDING_RECEIPT_UNAVAILABLE");
                    return new Proof(topicIdentity(broker.clusterId(),broker.topicId()),List.copyOf(receipts.values()));
                }finally{consumer.close(CLOSE_LIMIT);}
            }finally{admin.close(CLOSE_LIMIT);}
        }catch(InterruptedException interrupted){Thread.currentThread().interrupt();throw interrupted;}
        catch(KafkaException|ExecutionException|TimeoutException unavailable){throw rejected("KAFKA_RECOVERY_NATIVE_READ_UNAVAILABLE");}
    }

    static String topicIdentity(String clusterId,Uuid topicId){return Codec.sha256(clusterId+"/"+topicId);}

    static Destination matchingPhysicalTopic(KafkaMessagePublisher.Settings target,String expectedIdentity)throws Exception{
        long until=System.nanoTime()+NATIVE_LIMIT.toNanos();
        Admin admin=Admin.create(KafkaMessagePublisher.connectionProperties(target));
        try{
            Broker first=broker(admin,target,until);
            if(!first.equals(broker(admin,target,until))||!expectedIdentity.equals(topicIdentity(first.clusterId(),first.topicId())))
                return null;
            return new Destination(Codec.sha256("KAFKA:"+first.clusterId()),first.topicId().toString());
        }catch (org.apache.kafka.common.errors.InterruptException interrupted) {
            Thread.currentThread().interrupt();
            throw new InterruptedException();
        }finally{admin.close(CLOSE_LIMIT);}
    }

    /** Owner-side metadata only. Both reads are made against the destination's configured connection. */
    public static String inspectTopicIdentity(KafkaMessagePublisher.Settings target,long deadline)throws Exception{
        Admin admin=Admin.create(KafkaMessagePublisher.connectionProperties(target));
        try{
            Broker first=broker(admin,target,deadline);
            if(!first.equals(broker(admin,target,deadline)))throw rejected("KAFKA_RECOVERY_NATIVE_VIEW_CHANGED");
            return topicIdentity(first.clusterId(),first.topicId());
        }finally{admin.close(CLOSE_LIMIT);}
    }

    private static Broker broker(Admin admin,KafkaMessagePublisher.Settings target,long until)throws Exception{
        String cluster=admin.describeCluster().clusterId().get(remaining(until).toNanos(),TimeUnit.NANOSECONDS);
        TopicDescription topic=admin.describeTopics(List.of(target.topic())).allTopicNames()
                .get(remaining(until).toNanos(),TimeUnit.NANOSECONDS).get(target.topic());
        if(cluster==null||cluster.isBlank()||topic==null||topic.topicId()==null||Uuid.ZERO_UUID.equals(topic.topicId())||topic.partitions().size()!=1
                ||topic.partitions().get(0).partition()!=0||topic.partitions().get(0).replicas().size()!=target.replicas())
            throw rejected("KAFKA_RECOVERY_TOPIC_PROFILE_CHANGED");
        return new Broker(cluster,topic.topicId());
    }

    private static void inspectRecord(KafkaMessagePublisher.Settings target,String pipeline,Cut cut,Set<String> namespaces,
                                      Map<String,Receipt> receipts,ConsumerRecord<String,byte[]> record){
        String kind=header(record,"rivomesh_kind");
        if(kind==null||!EVENT_KINDS.contains(kind))throw rejected("KAFKA_RECOVERY_ENVELOPE_INVALID");
        if(!"BEGIN".equals(kind)&&!"COMMIT".equals(kind))return;
        byte[] body=record.value();
        if(body==null||body.length>target.maxMessageBytes())throw rejected("KAFKA_RECOVERY_ENVELOPE_INVALID");
        MessageEvent event;
        try{event=ENVELOPE.readValue(body);}
        catch(Exception invalid){throw rejected("KAFKA_RECOVERY_ENVELOPE_INVALID");}
        if(event==null||!event.supportedFormat()||!kind.equals(event.kind)||!pipeline.equals(event.pipelineId)||!target.targetId().equals(event.subscriptionId)
                ||!cut.generation().equals(event.generation)||event.namespace==null||!namespaces.contains(event.namespace)
                ||event.transactionId==null||!event.transactionId.equals(record.key())||event.sequence<1)
            throw rejected("KAFKA_RECOVERY_TOPIC_SCOPE_CHANGED");
        if(event.sequence>cut.acknowledged())throw rejected("KAFKA_RECOVERY_PUBLICATION_UNCERTAIN");
        if(event.sequence!=cut.acknowledged()||!"COMMIT".equals(kind))return;
        String id=MessageEvent.eventId(pipeline,cut.generation(),target.targetId(),
                MessageEvent.transactionEventKey(cut.transactionId(),event.namespace,"COMMIT"));
        if(!cut.transactionId().equals(event.transactionId)||!cut.transactionHash().equals(event.contentHash)
                ||!id.equals(event.id)||!id.equals(header(record,"rivomesh_event_id"))
                ||!(event.namespace+".__transactions").equals(header(record,"rivomesh_channel"))
                ||event.expectedChanges==null||!namespaces.equals(event.expectedChanges.keySet())||event.position==null)
            throw rejected("KAFKA_RECOVERY_PRECEDING_RECEIPT_CHANGED");
        String hash=Codec.sha256(body);
        Receipt first=receipts.putIfAbsent(event.namespace,new Receipt(event.namespace,Long.toString(record.offset()),hash));
        if(first!=null&&!first.payloadSha256().equals(hash))throw rejected("KAFKA_RECOVERY_PRECEDING_RECEIPT_CHANGED");
    }

    private static String header(ConsumerRecord<String,byte[]> record,String name){
        Iterator<Header> values=record.headers().headers(name).iterator();
        if(!values.hasNext())return null;
        byte[] value=values.next().value();
        if(value==null||values.hasNext())throw rejected("KAFKA_RECOVERY_ENVELOPE_INVALID");
        return new String(value,StandardCharsets.UTF_8);
    }
    private static Duration remaining(long until){
        long nanos=until-System.nanoTime();
        if(nanos<TimeUnit.MILLISECONDS.toNanos(1))throw rejected("KAFKA_RECOVERY_NATIVE_READ_TIMEOUT");
        return Duration.ofNanos(nanos);
    }
    private static IllegalStateException rejected(String code){return new IllegalStateException(code);}
}
