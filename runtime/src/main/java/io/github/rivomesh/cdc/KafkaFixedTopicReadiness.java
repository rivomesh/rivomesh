package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.PipelineConfig;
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

/** Read-only observations for a dedicated, pre-created Kafka topic. */
public final class KafkaFixedTopicReadiness {
    public static final String OBSERVED = "KAFKA_FIXED_TOPIC_PREREQUISITES_OBSERVED";
    public static final String REPLACED = "KAFKA_FIXED_TOPIC_ID_CHANGED";
    public static final String UNAVAILABLE = "KAFKA_FIXED_TOPIC_READ_UNAVAILABLE";

    public record Observation(String code,Long earliestOffset,Long latestOffset) {}

    private KafkaFixedTopicReadiness() {}

    public static boolean requested(JsonNode document) {
        if (document == null || !document.path("targets").isArray() || document.path("targets").isEmpty()) return false;
        var targets = document.path("targets");
        var last = targets.get(targets.size() - 1);
        return "KAFKA".equals(last.path("product").asText()) && last.path("messaging").hasNonNull("physicalTopic");
    }

    public static Observation inspect(PipelineConfig.Target target,KafkaPhysicalReceipt.Topic expected,long deadline)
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
            String name = target.messaging.topic;
            var first = metadata(admin, name, deadline);
            if (!same(first, expected)) return blocked(REPLACED);
            if (!partition(first.topic(), target.messaging.replicas))
                return blocked("KAFKA_FIXED_TOPIC_PARTITION_INVALID");
            var key = new TopicPartition(name, 0);
            var lower = admin.listOffsets(Map.of(key, OffsetSpec.earliest())).partitionResult(key);
            var upper = admin.listOffsets(Map.of(key, OffsetSpec.latest())).partitionResult(key);
            long earliest = await(lower, deadline).offset();
            long latest = await(upper, deadline).offset();
            var last = metadata(admin, name, deadline);
            if (!same(last, expected)) return blocked(REPLACED);
            if (!partition(last.topic(), target.messaging.replicas))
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

    private static boolean same(Metadata nativeTopic,KafkaPhysicalReceipt.Topic expected) {
        return nativeTopic.cluster() != null && !nativeTopic.cluster().isBlank() && nativeTopic.topic() != null
                && nativeTopic.topic().topicId() != null
                && expected.clusterSha256().equals(Codec.sha256("KAFKA:" + nativeTopic.cluster()))
                && expected.topicId().equals(nativeTopic.topic().topicId().toString());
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

    public static String action(String code) {
        return switch (code) {
            case OBSERVED -> "The topic and source cut were observed. Confirm dedicated producer permissions before a future apply.";
            case REPLACED, "KAFKA_FIXED_TOPIC_MISSING" ->
                    "Verify the broker connection and obtain the current UUID for a new dedicated topic before reviewing again.";
            case "KAFKA_FIXED_TOPIC_NONEMPTY" ->
                    "Use a new topic whose partition has never held records. Keep the existing topic and its history.";
            case "KAFKA_FIXED_TOPIC_PARTITION_INVALID" ->
                    "Choose a dedicated topic with one partition and the configured replica count.";
            case "KAFKA_FIXED_TOPIC_OWNED" -> "Choose a dedicated physical topic that is unused by the cluster.";
            case "KAFKA_FIXED_TOPIC_STRICT_CLUSTER_REQUIRED" ->
                    "Use a Ratis authority enrolled with fixed Kafka route enforcement.";
            case UNAVAILABLE -> "Check the readiness of the cluster and Kafka, and verify that the account can describe the topic and offsets.";
            default -> "Keep the stopped task unchanged and append one changes-only Kafka target with an explicit physical identity and automatic creation disabled.";
        };
    }
}
