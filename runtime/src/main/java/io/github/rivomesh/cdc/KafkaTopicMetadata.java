package io.github.rivomesh.cdc;

import io.github.rivomesh.Config;
import io.github.rivomesh.PipelineConfig;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.TopicListing;

import java.time.Duration;
import java.util.Collection;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

/** Existing-topic metadata using the selected Kafka connection profile. */
public final class KafkaTopicMetadata {
    private static final int REQUEST_MILLIS = 4000;
    private static final int CONNECT_MILLIS = 1500;

    private KafkaTopicMetadata() {}

    public static Collection<TopicListing> list(String endpoint) throws Exception {
        var target = new PipelineConfig.Target();
        target.id = "connection-explorer";
        target.url = endpoint;
        target.messaging = new PipelineConfig.Messaging();
        target.messaging.connectTimeoutMillis = CONNECT_MILLIS;
        target.messaging.requestTimeoutMillis = REQUEST_MILLIS;
        return list(KafkaMessagePublisher.connectionProperties(target));
    }

    public static Collection<TopicListing> listSource(Config.Source source) throws Exception {
        KafkaCdcSource.validateConnection(source);
        return list(KafkaCdcSource.connection(source));
    }

    private static Collection<TopicListing> list(Properties properties) throws Exception {
        properties.setProperty(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, Integer.toString(REQUEST_MILLIS));
        properties.setProperty(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, Integer.toString(REQUEST_MILLIS));
        properties.setProperty(AdminClientConfig.SOCKET_CONNECTION_SETUP_TIMEOUT_MS_CONFIG, Integer.toString(CONNECT_MILLIS));
        properties.setProperty(AdminClientConfig.ENABLE_METRICS_PUSH_CONFIG, "false");
        var admin = Admin.create(properties);
        try {
            // The all-topics metadata request has no requested name and cannot create a topic.
            var options = new ListTopicsOptions().listInternal(false).timeoutMs(REQUEST_MILLIS);
            return admin.listTopics(options).listings().get(REQUEST_MILLIS, TimeUnit.MILLISECONDS);
        } finally {
            admin.close(Duration.ZERO);
        }
    }
}
