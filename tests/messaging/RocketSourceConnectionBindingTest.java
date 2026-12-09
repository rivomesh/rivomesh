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

class RocketSourceConnectionBindingTest {
    @TempDir Path directory;

    @Test void rocketSourcePinsNameserversAndUsesOnlyTheSavedSourceCredential() throws Exception {
        try (var registry = new ConnectionRegistry(directory, null, null, () -> {})) {
            var sinkOnly = registry.save(null, Model.JSON.valueToTree(Map.of("id", "sink", "name", "MQ sink",
                    "product", "ROCKETMQ", "endpoint", "rocketmq://sink.example:9876")));
            assertTrue(Model.JSON.valueToTree(sinkOnly).at("/roles/SINK").isObject());
            assertTrue(Model.JSON.valueToTree(sinkOnly).at("/roles/SOURCE").isMissingNode());

            ObjectNode source = Model.JSON.valueToTree(Map.of("id", "rocket", "name", "MQ source", "product", "ROCKETMQ",
                    "endpoint", "rocketmq://nameserver.example:9876", "roles", Map.of("SOURCE", Map.of("rocketmq",
                            Map.of("cluster", "primary", "broker", "broker-a", "endpoints", List.of("rocketmq://alternate.example:9876"))))));
            var withCredential = source.deepCopy().put("credential", "fixture-incomplete-pair");
            assertEquals("ROCKETMQ_SOURCE_CREDENTIAL_PAIR_REQUIRED",
                    assertThrows(IllegalArgumentException.class, () -> registry.save(null, withCredential)).getMessage());
            var withTls = source.deepCopy().put("endpoint", "rocketmqs://nameserver.example:9876");
            assertEquals("CONNECTION_ENDPOINT_INVALID",
                    assertThrows(IllegalArgumentException.class, () -> registry.save(null, withTls)).getMessage());

            var sourceRole = (ObjectNode) source.at("/roles/SOURCE");
            sourceRole.put("username", "rocket-reader").put("credential", "fixture-source-acl-secret");
            var registered = registry.save(null, source);
            assertTrue(Model.JSON.valueToTree(registered).at("/roles/SOURCE/credentialConfigured").asBoolean());
            assertFalse(Model.JSON.writeValueAsString(registered).contains("fixture-source-acl-secret"));
            var pg = registry.save(null, Model.JSON.valueToTree(Map.of("id", "pg", "name", "PostgreSQL",
                    "product", "POSTGRESQL", "endpoint", "jdbc:postgresql://warehouse.example/landing",
                    "username", "writer", "credential", "fixture-pg-credential")));
            var pins = Model.JSON.valueToTree(Map.of("source", Map.of("id", "rocket", "revision", registered.get("revision")),
                    "targets", Map.of("pg", Map.of("id", "pg", "revision", pg.get("revision")))));
            ObjectNode draft = Model.JSON.valueToTree(Map.of("formatVersion", 1, "pipelineId", "rocket-landing",
                    "databases", List.of("rocketmq"), "source", Map.of("type", "ROCKETMQ", "clusterId", "origin",
                            "rocketmq", Map.of("topic", "orders", "groupId", "task-orders", "start", "LATEST")),
                    "targets", List.of(Map.of("id", "pg", "product", "POSTGRESQL", "syncMode", "INCREMENTAL_ONLY",
                            "mappings", Map.of("rocketmq", "landing")))));

            var resolved = ConnectionTaskBindings.materializeReferences(draft, pins, registry);
            var task = PipelineConfig.parse(Model.JSON.writeValueAsString(resolved), directory);
            assertEquals("rocketmq://nameserver.example:9876", task.source.brokerSourceOptions("rocketmq").path("url").textValue());
            assertEquals(io.github.rivomesh.cdc.Codec.JSON.valueToTree(List.of("rocketmq://alternate.example:9876")), task.source.brokerSourceOptions("rocketmq").path("endpoints"));
            assertEquals("primary", task.source.brokerSourceOptions("rocketmq").path("cluster").textValue());
            assertEquals("broker-a", task.source.brokerSourceOptions("rocketmq").path("broker").textValue());
            assertEquals("LATEST", task.source.brokerSourceOptions("rocketmq").path("start").textValue());
            assertEquals("rocket-reader", task.source.username);
            assertEquals("fixture-source-acl-secret", task.source.password);
            var portable = ConnectionTaskBindings.referenceTemplate(resolved);
            assertFalse(Model.JSON.writeValueAsString(portable).contains("fixture-source-acl-secret"));
            assertEquals(draft.at("/source/rocketmq"), portable.at("/source/rocketmq"));
            assertEquals(resolved, ConnectionTaskBindings.materializeReferences(portable, null, registry));

            ((ObjectNode) draft.at("/source/rocketmq")).put("broker", "another-broker");
            assertEquals("CONNECTION_TASK_INLINE_ENDPOINT", assertThrows(IllegalArgumentException.class,
                    () -> ConnectionTaskBindings.materializeReferences(draft, pins, registry)).getMessage());
        }
    }
}
