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

class PulsarConnectionBindingTest {
    @TempDir Path directory;

    @Test void aSourceReferencePinsPulsarAdminClusterAndSecurityWithoutExportingItsToken() throws Exception {
        try (var registry = new ConnectionRegistry(directory, null, null, () -> {})) {
            var targetOnly = registry.save(null, Model.JSON.valueToTree(Map.of("id", "pulsar-target", "name", "Target",
                    "product", "PULSAR", "endpoint", "pulsar://broker.example:6650")));
            var targetOnlyRoles = (ObjectNode) Model.JSON.valueToTree(targetOnly).path("roles");
            assertTrue(targetOnlyRoles.has("SINK"));
            assertFalse(targetOnlyRoles.has("SOURCE"));

            ObjectNode broker = Model.JSON.valueToTree(Map.of("id", "pulsar-source", "name", "Pulsar Source",
                    "product", "PULSAR", "endpoint", "pulsar+ssl://broker.example:6651", "roles", Map.of("SOURCE",
                            Map.of("credential", "fixture-pulsar-token", "pulsar", Map.of(
                                    "adminUrl", "https://admin.example:8443", "cluster", "primary", "listenerName", "edge",
                                    "tlsTrustCertsFilePath", "/etc/rivomesh/pulsar-ca.pem")))));
            var saved = registry.save(null, broker);
            assertFalse(Model.JSON.writeValueAsString(saved).contains("fixture-pulsar-token"));
            var pg = registry.save(null, Model.JSON.valueToTree(Map.of("id", "pg", "name", "PostgreSQL",
                    "product", "POSTGRESQL", "endpoint", "jdbc:postgresql://warehouse.example/landing",
                    "username", "writer", "credential", "fixture-pg-password")));
            ObjectNode pins = Model.JSON.valueToTree(Map.of("source", Map.of("id", "pulsar-source", "revision", saved.get("revision")),
                    "targets", Map.of("pg", Map.of("id", "pg", "revision", pg.get("revision")))));
            ObjectNode draft = Model.JSON.valueToTree(Map.of("formatVersion", 1, "pipelineId", "pulsar-landing",
                    "source", Map.of("type", "PULSAR", "clusterId", "origin", "pulsar",
                            Map.of("topic", "persistent://public/default/orders", "subscription", "orders")),
                    "databases", List.of("pulsar"), "targets", List.of(Map.of("id", "pg", "product", "POSTGRESQL",
                            "syncMode", "INCREMENTAL_ONLY", "mappings", Map.of("pulsar", "landing")))));
            var resolved = ConnectionTaskBindings.materializeReferences(draft, pins, registry);
            var task = PipelineConfig.parse(Model.JSON.writeValueAsString(resolved), directory);
            assertEquals("fixture-pulsar-token", task.source.password);
            assertEquals("https://admin.example:8443", task.source.pulsar.adminUrl);
            assertEquals("primary", task.source.pulsar.cluster);
            assertEquals("edge", task.source.pulsar.listenerName);
            assertEquals("/etc/rivomesh/pulsar-ca.pem", task.source.pulsar.tlsTrustCertsFilePath);

            var exported = ConnectionTaskBindings.referenceTemplate(resolved);
            var source = exported.path("source");
            assertFalse(source.has("password"));
            assertEquals(draft.path("source").path("pulsar"), source.path("pulsar"));
            assertEquals(resolved, ConnectionTaskBindings.materializeReferences(exported, null, registry));

            var profile = (ObjectNode) draft.at("/source/pulsar");
            profile.put("adminUrl", "https://unbound.example");
            var bad = assertThrows(IllegalArgumentException.class,
                    () -> ConnectionTaskBindings.materializeReferences(draft, pins, registry));
            assertEquals("CONNECTION_TASK_INLINE_ENDPOINT", bad.getMessage());

            broker.remove(List.of("id", "product"));
            broker.put("expectedRevision", saved.get("revision").toString());
            ((ObjectNode) broker.at("/roles/SOURCE")).remove("credential");
            ((ObjectNode) broker.at("/roles/SOURCE/pulsar")).put("adminUrl", "https://changed.example");
            var change = assertThrows(TaskService.Conflict.class, () -> registry.save("pulsar-source", broker));
            assertEquals("CONNECTION_REENTER_CREDENTIAL", change.getMessage());
        }
    }
}
