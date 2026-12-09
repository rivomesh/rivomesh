package io.github.rivomesh.cdc;

import io.github.rivomesh.api.FixedMessageDestination.Observation;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Checks that a dedicated, pre-created topic still has its reviewed identity and empty partition. */
final class KafkaFixedTopicProbe {
    private static final String OBSERVED = "KAFKA_FIXED_TOPIC_PREREQUISITES_OBSERVED";
    private static final String REPLACED = "KAFKA_FIXED_TOPIC_ID_CHANGED";
    private static final String UNAVAILABLE = "KAFKA_FIXED_TOPIC_READ_UNAVAILABLE";

    private KafkaFixedTopicProbe() {}

    static Observation inspect(KafkaMessagePublisher.Settings target,String brokerIdentity,String destinationIdentity,long deadline)
            throws InterruptedException {
        Admin admin = null;
        try {
            long available = deadline - System.nanoTime();
            if (available < TimeUnit.MILLISECONDS.toNanos(200)) return blocked(UNAVAILABLE);
            var connection = KafkaMessagePublisher.connectionProperties(target);
            String timeout = Long.toString(Math.max(100, Math.min(2000, TimeUnit.NANOSECONDS.toMillis(available))));
            connection.setProperty("default.api.timeout.ms", timeout);
            connection.setProperty("request.timeout.ms", timeout);
            connection.setProperty("socket.connection.setup.timeout.ms", timeout);
            connection.setProperty("socket.connection.setup.timeout.max.ms", timeout);
            admin = Admin.create(connection);
            String name = target.topic();
            var first = metadata(admin, name, deadline);
            if (!same(first, brokerIdentity, destinationIdentity)) return blocked(REPLACED);
            if (!partition(first.topic(), target.replicas()))
                return blocked("KAFKA_FIXED_TOPIC_PARTITION_INVALID");
            var key = new TopicPartition(name, 0);
            var lower = admin.listOffsets(Map.of(key, OffsetSpec.earliest())).partitionResult(key);
            var upper = admin.listOffsets(Map.of(key, OffsetSpec.latest())).partitionResult(key);
            long earliest = await(lower, deadline).offset();
            long latest = await(upper, deadline).offset();
            var last = metadata(admin, name, deadline);
            if (!same(last, brokerIdentity, destinationIdentity)) return blocked(REPLACED);
            if (!partition(last.topic(), target.replicas()))
                return blocked("KAFKA_FIXED_TOPIC_PARTITION_INVALID");
            if (earliest < 0 || latest < earliest) return blocked(UNAVAILABLE);
            return new Observation(earliest == 0 && latest == 0 ? OBSERVED : "KAFKA_FIXED_TOPIC_NONEMPTY", earliest, latest);
        } catch (InterruptException interrupted) {
            Thread.currentThread().interrupt();
            throw new InterruptedException("KAFKA_FIXED_TOPIC_REVIEW_INTERRUPTED");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw interrupted;
        } catch (ExecutionException failed) {
            return blocked(failed.getCause() instanceof UnknownTopicOrPartitionException
                    ? "KAFKA_FIXED_TOPIC_MISSING" : UNAVAILABLE);
        } catch (Exception unavailable) {
            return blocked(UNAVAILABLE);
        } finally {
            if (admin != null) admin.close(Duration.ZERO);
        }
    }

    private record Metadata(String cluster,TopicDescription topic) {}

    private static Metadata metadata(Admin admin,String name,long deadline) throws Exception {
        var cluster = admin.describeCluster().clusterId();
        var topic = admin.describeTopics(Set.of(name)).topicNameValues().get(name);
        return new Metadata(await(cluster, deadline), await(topic, deadline));
    }

    private static boolean same(Metadata nativeTopic,String brokerIdentity,String destinationIdentity) {
        return nativeTopic.cluster() != null && !nativeTopic.cluster().isBlank() && nativeTopic.topic() != null
                && nativeTopic.topic().topicId() != null
                && brokerIdentity.equals(Codec.sha256("KAFKA:" + nativeTopic.cluster()))
                && destinationIdentity.equals(nativeTopic.topic().topicId().toString());
    }

    private static boolean partition(TopicDescription topic,int replicas) {
        return !topic.isInternal() && topic.partitions().size() == 1 && topic.partitions().getFirst().partition() == 0
                && topic.partitions().getFirst().replicas().size() == replicas;
    }

    private static <T> T await(KafkaFuture<T> future,long deadline) throws Exception {
        long remaining = deadline - System.nanoTime();
        if (remaining <= 0) throw new TimeoutException();
        return future.get(remaining, TimeUnit.NANOSECONDS);
    }

    private static Observation blocked(String code) {
        return new Observation(code, null, null);
    }

}
