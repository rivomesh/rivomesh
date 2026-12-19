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

    @Test void sourceFormReportsSafeAdminAndTlsErrors() throws Exception {
        try (var registry = new ConnectionRegistry(directory, null, null, () -> {})) {
            var request = Model.JSON.readTree("""
                    {"id":"events","name":"Events","product":"PULSAR","username":"",
                     "endpoint":"pulsar://broker.example:6650","roles":{"SOURCE":{"pulsar":{
                     "cluster":"instance-pulsar-0","listenerName":"PUBLIC","tlsTrustCertsFilePath":null}},"SINK":{}}}
                    """);
            var options = (ObjectNode) request.at("/roles/SOURCE/pulsar");
            for (var invalid : Map.of("http://admin.example:8080/admin/v2", "PULSAR_SOURCE_ADMIN_URL_INVALID",
                    "https://admin.example:8443", "PULSAR_SOURCE_TLS_MISMATCH").entrySet()) {
                options.put("adminUrl", invalid.getKey());
                var failure = assertThrows(IllegalArgumentException.class, () -> registry.save(null, request));
                assertEquals(invalid.getValue(), failure.getMessage());
                assertTrue(io.github.rivomesh.cdc.BrokerMessageBindings.publicConfigurationCode(failure.getMessage()));
            }
            options.put("adminUrl", "http://admin.example:8080");
            assertEquals("events", registry.save(null, request).get("id"));
        }
    }

    @Test void aSourceReferencePinsPulsarAdminClusterAndSecurityWithoutExportingItsToken() throws Exception {
        try (var registry = new ConnectionRegistry(directory, null, null, () -> {})) {
            var targetOnly = registry.save(null, Model.JSON.valueToTree(Map.of("id", "pulsar-target", "name", "Target",
                    "product", "PULSAR", "endpoint", "pulsar://broker.example:6650")));
            var targetOnlyRoles = (ObjectNode) Model.JSON.valueToTree(targetOnly).path("roles");
            assertTrue(targetOnlyRoles.has("SINK"));
            assertFalse(targetOnlyRoles.has("SOURCE"));

            ObjectNode broker = Model.JSON.valueToTree(Map.of("id", "pulsar-source", "name", "Pulsar Source",
                    "product", "PULSAR", "endpoint", "pulsar+ssl://broker.example:6651", "credential", "fixture-pulsar-token", "roles", Map.of("SOURCE", Map.of("pulsar", Map.of(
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
            assertEquals("https://admin.example:8443", task.source.brokerSourceOptions("pulsar").path("adminUrl").textValue());
            assertEquals("primary", task.source.brokerSourceOptions("pulsar").path("cluster").textValue());
            assertEquals("edge", task.source.brokerSourceOptions("pulsar").path("listenerName").textValue());
            assertEquals("/etc/rivomesh/pulsar-ca.pem", task.source.brokerSourceOptions("pulsar").path("tlsTrustCertsFilePath").textValue());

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
            broker.remove("credential");
            var sourceOptions = (ObjectNode) broker.at("/roles/SOURCE/pulsar");
            sourceOptions.put("cluster", "instance-pulsar-0");
            var corrected = registry.save("pulsar-source", broker);
            assertTrue(Model.JSON.valueToTree(corrected).path("credentialConfigured").asBoolean());
            assertFalse(Model.JSON.writeValueAsString(corrected).contains("fixture-pulsar-token"));
            broker.put("expectedRevision", corrected.get("revision").toString());
            sourceOptions.put("cluster", "another-cluster");
            sourceOptions.put("listenerName", "private");
            assertEquals("CONNECTION_REENTER_CREDENTIAL", assertThrows(TaskService.Conflict.class,
                    () -> registry.save("pulsar-source", broker)).getMessage());
            sourceOptions.put("listenerName", "edge");
            ((ObjectNode) broker.at("/roles/SOURCE/pulsar")).put("adminUrl", "https://changed.example");
            var change = assertThrows(TaskService.Conflict.class, () -> registry.save("pulsar-source", broker));
            assertEquals("CONNECTION_REENTER_CREDENTIAL", change.getMessage());
        }
    }

    @Test void pulsarDestinationBindingUsesTheSavedListenerAndCanExplicitlyClearIt() throws Exception {
        try (var registry = new ConnectionRegistry(directory, null, null, () -> {})) {
            ObjectNode definition = Model.JSON.valueToTree(Map.of("id", "events", "name", "Events", "product", "PULSAR",
                    "endpoint", "pulsar://broker.example:6650", "username", ""));
            var settings = definition.putObject("roles").putObject("SINK");
            settings.put("listenerName", "bad listener");
            var invalid = assertThrows(IllegalArgumentException.class, () -> registry.save(null, definition));
            assertEquals("CONNECTION_PULSAR_LISTENER_NAME_INVALID", invalid.getMessage());
            settings.put("listenerName", "edge-1");
            var saved = registry.save(null, definition);
            assertEquals("edge-1", Model.JSON.valueToTree(saved).at("/roles/SINK/listenerName").asText());
            ObjectNode task = Model.JSON.valueToTree(Map.of("formatVersion", 1, "targets", List.of(Map.of(
                    "id", "events", "product", "PULSAR", "messaging", Map.of("listenerName", "manual")))));
            ObjectNode pins = Model.JSON.valueToTree(Map.of("targets", Map.of("events", Map.of(
                    "id", "events", "revision", saved.get("revision")))));
            var bound = ConnectionTaskBindings.materialize(task, pins, registry);
            assertEquals("edge-1", bound.at("/targets/0/messaging/listenerName").asText());

            definition.remove(List.of("id", "product"));
            definition.put("expectedRevision", saved.get("revision").toString());
            settings.putNull("listenerName");
            var updated = registry.save("events", definition);
            assertEquals("edge-1", bound.at("/targets/0/messaging/listenerName").asText());
            ((ObjectNode) pins.at("/targets/events")).put("revision", updated.get("revision").toString());
            var rebound = ConnectionTaskBindings.rebind(bound, pins, registry);
            assertTrue(rebound.at("/targets/0/messaging/listenerName").isMissingNode());
        }
    }
}
