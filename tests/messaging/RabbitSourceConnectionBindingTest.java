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
            assertEquals("https://queue-admin.example:15671", queueConfig.source.brokerSourceOptions("rabbitQueue").path("adminUrl").textValue());
            assertEquals("queue-fixture-secret", queueConfig.source.password);
            assertEquals("orders", queueConfig.source.brokerSourceOptions("rabbitQueue").path("queue").textValue());
            assertNull(queueConfig.source.brokerSourceOptions("rabbitStream"));

            var resolvedStream = ConnectionTaskBindings.materializeReferences(streamDefinition, streamPin, registry);
            var streamConfig = PipelineConfig.parse(Model.JSON.writeValueAsString(resolvedStream), directory);
            assertEquals("stream.example", streamConfig.source.brokerSourceOptions("rabbitStream").path("host").textValue());
            assertEquals(5558, streamConfig.source.brokerSourceOptions("rabbitStream").path("port").intValue());
            assertEquals("/payments", streamConfig.source.brokerSourceOptions("rabbitStream").path("vhost").textValue());
            assertEquals("stream-fixture-secret", streamConfig.source.password);
            assertNull(streamConfig.source.brokerSourceOptions("rabbitQueue"));

            var equivalent = resolvedStream.deepCopy();
            var equivalentStream = (ObjectNode) equivalent.at("/source/rabbitStream");
            equivalentStream.put("tls", false).putArray("additionalEndpoints");
            assertDoesNotThrow(() -> ConnectionTaskBindings.requireSameEndpoints(resolvedStream, equivalent));
            equivalentStream.put("tls", true).putArray("additionalEndpoints").add("rabbitmq-stream+tls://backup.example:5551/%2Fpayments");
            var changed = assertThrows(TaskService.Conflict.class,
                    () -> ConnectionTaskBindings.requireSameEndpoints(resolvedStream, equivalent));
            assertEquals("CONNECTION_TASK_ENDPOINT_CHANGED", changed.getMessage());

            var queueTemplate = ConnectionTaskBindings.referenceTemplate(resolvedQueue);
            var streamTemplate = ConnectionTaskBindings.referenceTemplate(resolvedStream);
            assertEquals(queueDefinition.at("/source/rabbitQueue"), queueTemplate.at("/source/rabbitQueue"));
            assertEquals(streamDefinition.at("/source/rabbitStream"), streamTemplate.at("/source/rabbitStream"));
            assertFalse(queueTemplate.path("source").has("password"));
            assertFalse(streamTemplate.path("source").has("password"));

            var mismatch = assertThrows(TaskService.Conflict.class,
                    () -> ConnectionTaskBindings.materializeReferences(queueDefinition, streamPin, registry));
            assertEquals("CONNECTION_PRODUCT_MISMATCH", mismatch.getMessage());

            var update = Model.JSON.createObjectNode().put("expectedRevision", (String) queue.get("revision"))
                    .put("name", "Queue").put("endpoint", "amqps://queue.example:5671/main");
            var updatedRoles = update.putObject("roles");
            updatedRoles.putObject("SOURCE");
            updatedRoles.putObject("SINK").put("username", "publisher").put("credential", "target-only-secret");
            var updated = registry.save("queue", update);
            assertEquals("RABBITMQ_QUEUE", updated.get("product"));
            assertTrue(MessageDestinationConnection.supports("RABBITMQ_QUEUE"));
            var mysql = registry.save(null, Model.JSON.valueToTree(Map.of("id", "mysql", "name", "MySQL",
                    "product", "MYSQL", "endpoint", "jdbc:mysql://db.example:3306", "username", "reader",
                    "roles", Map.of("SOURCE", Map.of()))));
            ObjectNode mysqlToAmqp = Model.JSON.valueToTree(Map.of("formatVersion", 1, "pipelineId", "mysql-to-amqp",
                    "source", Map.of("type", "MYSQL", "clusterId", "origin", "serverId", 174911),
                    "databases", List.of("business"), "targets", List.of(Map.of("id", "amqp", "product", "RABBITMQ",
                            "syncMode", "INCREMENTAL_ONLY", "mappings", Map.of("business", "orders")))));
            ObjectNode mysqlToAmqpPins = Model.JSON.valueToTree(Map.of("source", Map.of("id", "mysql", "revision", mysql.get("revision")),
                    "targets", Map.of("amqp", Map.of("id", "queue", "revision", updated.get("revision")))));
            var resolvedAmqp = ConnectionTaskBindings.materializeReferences(mysqlToAmqp, mysqlToAmqpPins, registry);
            assertEquals("RABBITMQ", resolvedAmqp.at("/targets/0/product").asText());
            assertEquals("publisher", resolvedAmqp.at("/targets/0/username").asText());
            assertFalse(Model.JSON.writeValueAsString(ConnectionTaskBindings.referenceTemplate(resolvedAmqp)).contains("target-only-secret"));
        }
    }

    @Test void oneAmqpConnectionProvidesIndependentRolesAndRetainsQueueTaskReferences() throws Exception {
        try (var registry = new ConnectionRegistry(directory, null, null, () -> {})) {
            var request = Model.JSON.createObjectNode().put("id", "amqp").put("name", "RabbitMQ")
                    .put("product", "RABBITMQ").put("endpoint", "amqps://queue.example:5671/main");
            var roles = request.putObject("roles");
            roles.putObject("SOURCE").put("username", "reader").put("credential", "reader-secret")
                    .putObject("rabbitQueue").put("adminUrl", "https://queue-admin.example:15671");
            roles.putObject("SINK").put("username", "writer").put("credential", "writer-secret");
            var saved = registry.save(null, request);
            String revision = (String) saved.get("revision");
            var task = draft("RABBITMQ_QUEUE", "rabbitQueue", Map.of("queue", "orders"));
            var pg = registry.save(null, Model.JSON.valueToTree(Map.of("id", "pg", "name", "PostgreSQL",
                    "product", "POSTGRESQL", "endpoint", "jdbc:postgresql://warehouse.example/landing",
                    "username", "land", "credential", "pg-secret")));
            var resolved = ConnectionTaskBindings.materializeReferences(task, pins("amqp", revision, pg.get("revision")), registry);
            assertEquals("RABBITMQ_QUEUE", resolved.at("/source/type").asText());
            assertEquals("reader", resolved.at("/source/username").asText());
            assertEquals("https://queue-admin.example:15671", resolved.at("/source/rabbitQueue/adminUrl").asText());
            assertEquals("writer", registry.binding("amqp", revision).forRole(ConnectionRegistry.Role.SINK).username());
            assertFalse(Model.JSON.writeValueAsString(saved).contains("-secret"));
            assertTrue(ConnectionRegistry.products().stream().filter(row -> row.get("id").equals("RABBITMQ"))
                    .anyMatch(row -> row.get("connectionProbeRoles").equals(List.of("SINK", "SOURCE"))));

            var legacy = registry.save(null, Model.JSON.valueToTree(Map.of("id", "legacy", "name", "Legacy",
                    "product", "RABBITMQ", "endpoint", "amqps://queue.example:5671/main", "username", "writer")));
            assertEquals(java.util.Set.of(ConnectionRegistry.Role.SINK), ((Map<?, ?>) legacy.get("roles")).keySet());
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
