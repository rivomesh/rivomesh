package io.github.rivomesh.cdc;

import io.github.rivomesh.api.MessageSourceProvider.CatalogResource;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ListTopicsOptions;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

/** Existing-topic metadata using the selected Kafka connection profile. */
final class KafkaTopicCatalog {
    private static final int REQUEST_MILLIS = 4000;
    private static final int CONNECT_MILLIS = 1500;

    private KafkaTopicCatalog() {}

    static List<CatalogResource> list(Properties properties) throws Exception {
        properties.setProperty(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, Integer.toString(REQUEST_MILLIS));
        properties.setProperty(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, Integer.toString(REQUEST_MILLIS));
        properties.setProperty(AdminClientConfig.SOCKET_CONNECTION_SETUP_TIMEOUT_MS_CONFIG, Integer.toString(CONNECT_MILLIS));
        properties.setProperty(AdminClientConfig.ENABLE_METRICS_PUSH_CONFIG, "false");
        var admin = Admin.create(properties);
        try {
            // The all-topics metadata request has no requested name and cannot create a topic.
            var options = new ListTopicsOptions().listInternal(false).timeoutMs(REQUEST_MILLIS);
            return admin.listTopics(options).listings().get(REQUEST_MILLIS, TimeUnit.MILLISECONDS).stream()
                    .map(topic -> new CatalogResource(topic.name(), topic.isInternal())).toList();
        } finally {
            admin.close(Duration.ZERO);
        }
    }
}
