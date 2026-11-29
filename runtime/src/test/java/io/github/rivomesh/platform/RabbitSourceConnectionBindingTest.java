package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.Model;
import io.github.rivomesh.PipelineConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class RabbitSourceConnectionBindingTest {
    @TempDir Path directory;

    @Test void queueAndStreamHaveIndependentSourceBindingsAndPortableConnections() throws Exception {
        try (var registry = new ConnectionRegistry(directory, null, null, () -> {})) {
            var queue = registry.save(null, Model.JSON.valueToTree(Map.of("id", "queue", "name", "Queue",
                    "product", "RABBITMQ_QUEUE", "endpoint", "amqps://queue.example:5671/main",
                    "roles", Map.of("SOURCE", Map.of("username", "queue-reader", "credential", "queue-fixture-secret",
                            "rabbitQueue", Map.of("adminUrl", "https://queue-admin.example:15671"))))));
            var stream = registry.save(null, Model.JSON.valueToTree(Map.of("id", "stream", "name", "Stream",
                    "product", "RABBITMQ_STREAM", "endpoint", "rabbitmq-stream://stream.example:5558/%2Fpayments",
                    "roles", Map.of("SOURCE", Map.of("username", "stream-reader", "credential", "stream-fixture-secret")))));
            var pg = registry.save(null, Model.JSON.valueToTree(Map.of("id", "pg", "name", "PostgreSQL", "product", "POSTGRESQL",
                    "endpoint", "jdbc:postgresql://warehouse.example/landing", "username", "writer", "credential", "pg-fixture-secret")));
            assertFalse(Model.JSON.writeValueAsString(queue).contains("queue-fixture-secret"));
            assertFalse(Model.JSON.writeValueAsString(stream).contains("stream-fixture-secret"));
            var queueDefinition = draft("RABBITMQ_QUEUE", "rabbitQueue", Map.of("queue", "orders"));
            var streamDefinition = draft("RABBITMQ_STREAM", "rabbitStream", Map.of("stream", "orders", "consumer", "orders-reader"));
            var queuePin = pins("queue", queue.get("revision"), pg.get("revision"));
            var streamPin = pins("stream", stream.get("revision"), pg.get("revision"));

            var resolvedQueue = ConnectionTaskBindings.materializeReferences(queueDefinition, queuePin, registry);
            var queueConfig = PipelineConfig.parse(Model.JSON.writeValueAsString(resolvedQueue), directory);
            assertEquals("https://queue-admin.example:15671", queueConfig.source.rabbitQueue.adminUrl);
            assertEquals("queue-fixture-secret", queueConfig.source.password);
            assertEquals("orders", queueConfig.source.rabbitQueue.queue);
            assertNull(queueConfig.source.rabbitStream);

            var resolvedStream = ConnectionTaskBindings.materializeReferences(streamDefinition, streamPin, registry);
            var streamConfig = PipelineConfig.parse(Model.JSON.writeValueAsString(resolvedStream), directory);
            assertEquals("stream.example", streamConfig.source.rabbitStream.host);
            assertEquals(5558, streamConfig.source.rabbitStream.port);
            assertEquals("/payments", streamConfig.source.rabbitStream.vhost);
            assertEquals("stream-fixture-secret", streamConfig.source.password);
            assertNull(streamConfig.source.rabbitQueue);

            var queueTemplate = ConnectionTaskBindings.referenceTemplate(resolvedQueue);
            var streamTemplate = ConnectionTaskBindings.referenceTemplate(resolvedStream);
            assertEquals(queueDefinition.at("/source/rabbitQueue"), queueTemplate.at("/source/rabbitQueue"));
            assertEquals(streamDefinition.at("/source/rabbitStream"), streamTemplate.at("/source/rabbitStream"));
            assertFalse(queueTemplate.path("source").has("password"));
            assertFalse(streamTemplate.path("source").has("password"));

            var mismatch = assertThrows(TaskService.Conflict.class,
                    () -> ConnectionTaskBindings.materializeReferences(queueDefinition, streamPin, registry));
            assertEquals("CONNECTION_PRODUCT_MISMATCH", mismatch.getMessage());
        }
    }

    private static ObjectNode draft(String sourceType, String option, Map<String, String> values) {
        return Model.JSON.valueToTree(Map.of("formatVersion", 1, "pipelineId", "rabbit-landing",
                "source", Map.of("type", sourceType, "clusterId", "origin", option, values),
                "databases", List.of("rabbitmq"), "targets", List.of(Map.of("id", "pg", "product", "POSTGRESQL",
                        "syncMode", "INCREMENTAL_ONLY", "mappings", Map.of("rabbitmq", "landing")))));
    }

    private static ObjectNode pins(String source, Object revision, Object targetRevision) {
        return Model.JSON.valueToTree(Map.of("source", Map.of("id", source, "revision", revision),
                "targets", Map.of("pg", Map.of("id", "pg", "revision", targetRevision))));
    }
}
