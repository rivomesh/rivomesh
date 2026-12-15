package io.github.rivomesh.cdc;

import io.github.rivomesh.SyncFailure;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.errors.ApiException;
import org.apache.kafka.common.errors.RetriableException;

import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

final class KafkaIngressTransport {
    static final int TIMEOUT_MILLIS = 10_000;
    static final int MAX_PARTITIONS = 512;

    private KafkaIngressTransport() {}

    record Topic(String cluster, String id, String name, List<Integer> partitions) {
        String identity() {
            return Codec.encode(this);
        }

        boolean samePhysicalTopic(Topic other) {
            return cluster.equals(other.cluster) && id.equals(other.id);
        }
    }

    static Topic inspect(Admin admin, String name) throws Exception {
        String cluster = await(admin.describeCluster().clusterId());
        var topics = await(admin.describeTopics(Set.of(name)).allTopicNames());
        var topic = topics.get(name);
        if (cluster == null || !cluster.matches("[A-Za-z0-9_-]{1,128}") || topic == null || topic.isInternal()
                || topic.topicId() == null || Uuid.ZERO_UUID.equals(topic.topicId())
                || topic.partitions().isEmpty() || topic.partitions().size() > MAX_PARTITIONS)
            throw new IllegalStateException("KAFKA_NATIVE_TOPIC_IDENTITY_REQUIRED");
        var partitions = topic.partitions().stream().map(p -> p.partition()).sorted().toList();
        for (int i = 0; i < partitions.size(); i++) {
            if (partitions.get(i) != i) throw new IllegalStateException("KAFKA_NATIVE_PARTITIONS_INVALID");
        }
        return new Topic(cluster, topic.topicId().toString(), name, partitions);
    }

    static void pemTrust(Properties properties, String path) {
        if (path != null) {
            properties.setProperty(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, "PEM");
            properties.setProperty(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, io.github.rivomesh.api.BrokerCa.resolve(path));
        }
    }

    static <T> T await(Future<T> future) throws Exception {
        return future.get(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
    }

    static Exception failure(String stage, Exception error) {
        Throwable cause = error;
        while (cause instanceof ExecutionException && cause.getCause() != null) cause = cause.getCause();
        if (cause instanceof RetriableException || cause instanceof TimeoutException)
            return new SyncFailure("KAFKA_REQUEST_UNCONFIRMED", stage, true,
                    "The Kafka request was not confirmed", error, null, 0, null);
        if (cause instanceof ApiException)
            return new SyncFailure("KAFKA_REQUEST_REJECTED", stage, false,
                    "Kafka rejected the operation", error, null, 0, null);
        return error;
    }
}
