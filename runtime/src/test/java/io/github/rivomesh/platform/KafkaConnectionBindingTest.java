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

class KafkaConnectionBindingTest {
    @TempDir Path directory;

    @Test void pinnedSourceSuppliesCredentialsAndBootstrapWhileTheTaskOwnsTheTopicAndOffsets() throws Exception {
        try (var registry = new ConnectionRegistry(directory, null, null, () -> {})) {
            Map<String, Object> kafka = registry.save(null, Model.JSON.valueToTree(Map.of(
                    "id", "broker", "name", "Kafka", "product", "KAFKA", "endpoint", "kafka://initial.example",
                    "roles", Map.of("SOURCE", Map.of("username", "consumer", "credential", "fixture-private",
                            "kafka", Map.of("additionalBootstrapServers", List.of("alternate.example:9093"),
                                    "securityProtocol", "SASL_SSL", "saslMechanism", "SCRAM-SHA-512",
                                    "tlsTrustCertsFilePath", "/etc/ssl/kafka-fixture.pem"))))));
            assertFalse(Model.JSON.writeValueAsString(kafka).contains("fixture-private"));
            var postgres = registry.save(null, Model.JSON.valueToTree(Map.of(
                    "id", "landing", "name", "PostgreSQL", "product", "POSTGRESQL", "endpoint", "jdbc:postgresql://pg/sink",
                    "username", "warehouse", "credential", "fixture-writer")));
            var pins = Model.JSON.valueToTree(Map.of("source", Map.of("id", "broker", "revision", kafka.get("revision")),
                    "targets", Map.of("pg", Map.of("id", "landing", "revision", postgres.get("revision")))));
            ObjectNode draft = Model.JSON.valueToTree(Map.of("formatVersion", 1, "pipelineId", "kafka-landing",
                    "source", Map.of("type", "KAFKA", "clusterId", "broker-cluster", "kafka",
                            Map.of("topic", "orders", "groupId", "orders-to-pg", "start", "LATEST")),
                    "databases", List.of("kafka"), "targets", List.of(Map.of("id", "pg", "product", "POSTGRESQL",
                            "syncMode", "INCREMENTAL_ONLY", "mappings", Map.of("kafka", "landing")))));
            var resolved = ConnectionTaskBindings.materializeReferences(draft, pins, registry);
            var validated = PipelineConfig.parse(Model.JSON.writeValueAsString(resolved), directory);
            assertEquals(List.of("initial.example:9092", "alternate.example:9093"), validated.source.kafka.bootstrapServers);
            assertEquals("consumer", validated.source.username);
            assertEquals("fixture-private", validated.source.password);
            assertEquals("SASL_SSL", validated.source.kafka.securityProtocol);
            assertEquals("LATEST", validated.source.kafka.start);
            assertEquals("orders", validated.source.kafka.topic);

            var exported = ConnectionTaskBindings.referenceTemplate(resolved);
            assertFalse(exported.at("/source/kafka").has("bootstrapServers"));
            assertFalse(exported.at("/source/kafka").has("tlsTrustCertsFilePath"));
            assertFalse(exported.at("/source").has("username"));
            assertFalse(exported.at("/source").has("password"));
            var imported = ConnectionTaskBindings.materializeReferences(exported, null, registry);
            assertEquals(resolved, imported);

            ((ObjectNode) draft.at("/source/kafka")).putArray("bootstrapServers").add("unbound.example:9092");
            var inline = assertThrows(IllegalArgumentException.class,
                    () -> ConnectionTaskBindings.materializeReferences(draft, pins, registry));
            assertEquals("CONNECTION_TASK_INLINE_ENDPOINT", inline.getMessage());

            var altered = resolved.deepCopy();
            ((ObjectNode) altered.at("/source/kafka")).putArray("bootstrapServers").add("changed.example:9092");
            var changed = assertThrows(TaskService.Conflict.class,
                    () -> ConnectionTaskBindings.requireSameEndpoints(resolved, altered));
            assertEquals("CONNECTION_TASK_ENDPOINT_CHANGED", changed.getMessage());
        }
    }
}
