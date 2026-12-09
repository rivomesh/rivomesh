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
            assertEquals(io.github.rivomesh.cdc.Codec.JSON.valueToTree(List.of("initial.example:9092", "alternate.example:9093")), validated.source.brokerSourceOptions("kafka").path("bootstrapServers"));
            assertEquals("consumer", validated.source.username);
            assertEquals("fixture-private", validated.source.password);
            assertEquals("SASL_SSL", validated.source.brokerSourceOptions("kafka").path("securityProtocol").textValue());
            assertEquals("LATEST", validated.source.brokerSourceOptions("kafka").path("start").textValue());
            assertEquals("orders", validated.source.brokerSourceOptions("kafka").path("topic").textValue());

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

    @Test void kafkaDestinationInheritsPinnedTlsParameters() throws Exception {
        try (var registry = new ConnectionRegistry(directory, null, null, () -> {})) {
            String source = registry.save(null, Model.JSON.readTree("""
                    {"id":"orders","name":"Orders","product":"MYSQL","endpoint":"jdbc:mysql://db.example:3306",
                     "roles":{"SOURCE":{"username":"reader"}}}
                    """)).get("revision").toString();
            String sink = registry.save(null, Model.JSON.readTree("""
                    {"id":"secure-kafka","name":"Secure Kafka","product":"KAFKA","endpoint":"kafka://kafka.example:9093",
                     "roles":{"SINK":{"username":"publisher","credential":"publisher-password","kafka":{
                       "securityProtocol":"SASL_SSL","saslMechanism":"SCRAM-SHA-256","tlsTrustCertsFilePath":"/trust/broker.pem",
                       "additionalBootstrapServers":["secondary.example:9093"]}}}}
                    """)).get("revision").toString();
            var task = Model.JSON.readTree("""
                    {"formatVersion":1,"source":{"type":"MYSQL"},"databases":["sales"],
                     "targets":[{"id":"kafka","product":"KAFKA","messaging":{"topic":"orders"}}]}
                    """);
            var bindings = Model.JSON.valueToTree(Map.of("source", Map.of("id", "orders", "revision", source),
                    "targets", Map.of("kafka", Map.of("id", "secure-kafka", "revision", sink))));
            var result = ConnectionTaskBindings.materialize(task, bindings, registry);
            assertEquals("publisher-password", result.at("/targets/0/password").asText());
            assertEquals("SASL_SSL", result.at("/targets/0/messaging/securityProtocol").asText());
            assertEquals("SCRAM-SHA-256", result.at("/targets/0/messaging/saslMechanism").asText());
            assertEquals("/trust/broker.pem", result.at("/targets/0/messaging/tlsTrustCertsFilePath").asText());
            assertEquals("kafka://secondary.example:9093", result.at("/targets/0/messaging/endpoints/0").asText());
            assertEquals("orders", result.at("/targets/0/messaging/topic").asText());
        }
    }
}
