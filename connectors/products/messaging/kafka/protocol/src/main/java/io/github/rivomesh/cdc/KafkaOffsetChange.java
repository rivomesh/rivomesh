package io.github.rivomesh.cdc;

import io.github.rivomesh.api.WorkspaceMutation.*;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsSpec;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.ConsumerGroupState;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

/** A single existing commit in an inactive group. No group creation, subscription or delivery. */
record KafkaOffsetChange(String group, int partition, long before, long after) {
    static KafkaOffsetChange parse(String original,String replacement) {
        if (!original.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}:(0|[1-9][0-9]{0,5}):(0|[1-9][0-9]{0,18})")
                || !replacement.matches("0|[1-9][0-9]{0,18}")) throw invalid();
        String[] parts=original.split(":");
        var change=new KafkaOffsetChange(parts[0],Integer.parseInt(parts[1]),Long.parseLong(parts[2]),Long.parseLong(replacement));
        if (change.before==change.after) throw invalid();
        return change;
    }
    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("WORKSPACE_MUTATION_INVALID");
    }
    private OffsetAndMetadata commit(Admin admin,TopicPartition tp) throws Exception {
        var spec=new ListConsumerGroupOffsetsSpec().topicPartitions(List.of(tp));
        return admin.listConsumerGroupOffsets(Map.of(group,spec)).partitionsToOffsetAndMetadata(group)
                .get(5,TimeUnit.SECONDS).get(tp);
    }
    private String version(Admin admin,TopicPartition tp) throws Exception {
        var cluster=admin.describeCluster().clusterId().get(5,TimeUnit.SECONDS);
        var topic=admin.describeTopics(List.of(tp.topic())).topicNameValues().get(tp.topic()).get(5,TimeUnit.SECONDS);
        if (cluster==null || cluster.isBlank() || topic.isInternal() || Uuid.ZERO_UUID.equals(topic.topicId())
                || topic.partitions().stream().noneMatch(p->p.partition()==partition)) return null;
        org.apache.kafka.clients.admin.ConsumerGroupDescription description;
        try {
            description=admin.describeConsumerGroups(List.of(group)).describedGroups().get(group).get(5,TimeUnit.SECONDS);
        } catch (java.util.concurrent.ExecutionException failure) {
            if (failure.getCause() instanceof org.apache.kafka.common.errors.GroupIdNotFoundException) return null;
            throw failure;
        }
        if (description.state()!=ConsumerGroupState.EMPTY || !description.members().isEmpty()) return null;
        long start=admin.listOffsets(Map.of(tp,OffsetSpec.earliest())).partitionResult(tp).get(5,TimeUnit.SECONDS).offset();
        long end=admin.listOffsets(Map.of(tp,OffsetSpec.latest())).partitionResult(tp).get(5,TimeUnit.SECONDS).offset();
        var current=commit(admin,tp);
        if (start<0 || after<start || after>end || current==null || current.offset()!=before) return null;
        String id=cluster+"/"+topic.topicId()+"/"+group+"/"+partition+"/"+before+"/"+current.leaderEpoch()+"/"+current.metadata();
        return Codec.sha256(id.getBytes(StandardCharsets.UTF_8));
    }
    private Admin open(Properties props) {
        // Kafka admin needs a coordinator lookup before the group operation.
        props.put("retries","1");
        return Admin.create(props);
    }
    String inspect(Properties props,String topic) throws Exception {
        var admin=open(props);
        try {
            var value=version(admin,new TopicPartition(topic,partition));
            if (value==null) throw invalid();
            return value;
        } finally { admin.close(Duration.ofMillis(250)); }
    }
    Receipt execute(Properties props,String topic,Plan plan,String request,String node) throws Exception {
        var tp=new TopicPartition(topic,partition);
        var item=plan.items().getFirst();
        var admin=open(props);
        try {
            if (!item.version().equals(version(admin,tp)) || !Instant.now().isBefore(plan.expiresAt()))
                return new Receipt(request,plan.id(),node,null,List.of(
                        new Result(item.handle(),State.REJECTED,null,"STREAM_POSITION_CHANGED")),Instant.now());
            var update=new OffsetAndMetadata(after,"rivomesh-"+plan.id());
            admin.alterConsumerGroupOffsets(group,Map.of(tp,update)).all().get(5,TimeUnit.SECONDS);
            boolean verified=false;
            try {
                var observed=commit(admin,tp);
                verified=observed!=null && observed.offset()==after && update.metadata().equals(observed.metadata());
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            } catch (Exception unavailable) {
                // Acknowledged change. Preserve that fact when the independent read fails.
            }
            var result=verified ? new Result(item.handle(),State.APPLIED,1L,"APPLIED")
                    : new Result(item.handle(),State.COMMITTED_READBACK_FAILED,1L,"OFFSET_READBACK_FAILED");
            return new Receipt(request,plan.id(),node,partition+":"+after,List.of(result),Instant.now());
        } finally { admin.close(Duration.ofMillis(250)); }
    }
}
