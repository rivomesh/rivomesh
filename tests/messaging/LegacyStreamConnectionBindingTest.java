package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.Model;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

class LegacyStreamConnectionBindingTest {
    @TempDir Path directory;

    @Test void legacyStreamsKeepTheirDistinctConnectionBindings() throws Exception {
        try (var registry = new ConnectionRegistry(directory, null, null, () -> {})) {
            var target = registry.save(null, Model.JSON.valueToTree(Map.of("id", "warehouse", "name", "Warehouse",
                    "product", "POSTGRESQL", "endpoint", "jdbc:postgresql://warehouse.example/landing",
                    "username", "writer", "credential", "fixture-only")));
            for (String product : List.of("NATS_JETSTREAM", "REDIS_STREAMS")) {
                boolean nats = product.equals("NATS_JETSTREAM");
                String group = nats ? "natsJetStream" : "redisStreams";
                String namespace = nats ? "nats" : "redis";
                String endpoint = nats ? "nats://broker.example:4222" : "redis://broker.example:6379/0";
                String id = namespace + "-source";
                var extra = List.of("nats://backup.example:4222");
                var saved = registry.save(null, Model.JSON.valueToTree(Map.of("id", id, "name", id, "product", product,
                        "endpoint", endpoint, "roles", Map.of("SOURCE", nats ? Map.of(group, Map.of("endpoints", extra)) : Map.of()))));
                ObjectNode draft = Model.JSON.valueToTree(Map.of("formatVersion", 1, "pipelineId", id,
                        "databases", List.of(namespace), "source", Map.of("type", product, group,
                                Map.of("stream", "orders", nats ? "durable" : "groupId", "reader")),
                        "targets", List.of(Map.of("id", "target", "product", "POSTGRESQL",
                                "syncMode", "INCREMENTAL_ONLY", "mappings", Map.of(namespace, "landing")))));
                ObjectNode pins = Model.JSON.valueToTree(Map.of("source", Map.of("id", id, "revision", saved.get("revision")),
                        "targets", Map.of("target", Map.of("id", "warehouse", "revision", target.get("revision")))));
                var resolved = ConnectionTaskBindings.materializeReferences(draft, pins, registry);
                String path = "/source/" + group;
                assertEquals(endpoint, resolved.at(path + "/url").asText());
                if (nats) assertEquals(Model.JSON.valueToTree(extra), resolved.at(path + "/endpoints"));
                else assertTrue(resolved.at(path + "/endpoints").isMissingNode());
                var template = ConnectionTaskBindings.referenceTemplate(resolved);
                assertEquals(draft.at(path), template.at(path));
                assertEquals(resolved, ConnectionTaskBindings.materializeReferences(template, null, registry));
                ((ObjectNode) draft.at(path)).putArray("endpoints");
                var inline = assertThrows(IllegalArgumentException.class,
                        () -> ConnectionTaskBindings.materializeReferences(draft, pins, registry));
                assertEquals("CONNECTION_TASK_INLINE_ENDPOINT", inline.getMessage());
            }
        }
    }

    @Test void ibmMqProbeReportsWhenTheOptionalDriverIsMissing() {
        var login = new ConnectionRegistry.Definition("ibm-mq", "fixture", "IBM MQ", "IBM_MQ",
                "ibmmq://127.0.0.1:1414/QM1/APP.SVRCONN", "app", "fixture", null, null, null);
        assertEquals("IBM_MQ_SDK_UNAVAILABLE", MessageDestinationConnection.observe(login));
    }
}
