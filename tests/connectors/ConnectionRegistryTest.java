package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import io.github.rivomesh.Model;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static io.github.rivomesh.platform.BrowserSessionsTest.request;
import static io.github.rivomesh.platform.BrowserSessionsTest.requestJson;
import static org.junit.jupiter.api.Assertions.*;

class ConnectionRegistryTest {
    @TempDir Path directory;

    @Test void nativeLoginUsesResolvedCredentialsWithoutAddingStoredProperties() {
        var definition = new ConnectionRegistry.Definition("id", "revision", "name", "REDIS",
                "endpoint", "role", "fixture", "created", "updated", null);
        var login = definition.nativeLogin();
        assertEquals("endpoint", login.endpoint());
        assertEquals("role", login.username());
        assertEquals("fixture", login.credential());
        assertNotNull(login.jdbc());
        assertFalse(login.toString().contains("fixture"));
        assertFalse(Model.JSON.valueToTree(definition).has("nativeLogin"));
    }

    @Test void referenceOnlyTaskApiExportsAndReimportsPinnedConnectionsWithoutCredentials() throws Exception {
        var config = new PlatformConfig();
        config.port = 0;
        config.authToken = PlatformTest.TOKEN;
        config.tasksDirectory = directory.resolve("tasks").toString();
        config.dataDirectory = directory.resolve("data").toString();
        config.users.add(PlatformTest.user("viewer", PlatformConfig.Role.VIEWER, BrowserSessionsTest.VIEWER));
        String admin = "Bearer " + config.authToken;
        try (var tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(config, tasks)) {
            server.start();
            var source = requestJson(server, "POST", "/api/connections", Map.of(
                    "id", "saved-source", "name", "Saved source", "product", "MYSQL",
                    "endpoint", "jdbc:mysql://source.example:3307", "username", "fixture_capture",
                    "credential", "fixture-capture-password"), "Authorization", admin);
            var target = requestJson(server, "POST", "/api/connections", Map.of(
                    "id", "saved-target", "name", "Saved target", "product", "POSTGRESQL",
                    "endpoint", "jdbc:postgresql://target.example:5432/warehouse", "username", "fixture_writer",
                    "credential", "fixture-target-password"), "Authorization", admin);
            assertEquals(201, source.status, source.text);
            assertEquals(201, target.status, target.text);
            String sourceRevision = Model.JSON.readTree(source.text).path("revision").asText();
            String targetRevision = Model.JSON.readTree(target.text).path("revision").asText();
            var bindings = Map.of("source", Map.of("id", "saved-source", "revision", sourceRevision), "targets",
                    Map.of("warehouse", Map.of("id", "saved-target", "revision", targetRevision)));
            ObjectNode draft = Model.JSON.valueToTree(Map.of("formatVersion", 1, "pipelineId", "reference-pipeline",
                    "nodeId", "bound", "source", Map.of("type", "MYSQL", "clusterId", "orders", "serverId", 990001),
                    "databases", List.of("orders"), "targets", List.of(Map.of("id", "warehouse", "product", "POSTGRESQL",
                            "metadataSchema", "rivomesh_meta", "mappings", Map.of("orders", "analytics")))));
            String tasksApi = "/api/v1/tasks";
            var missingReferences = requestJson(server, "POST", tasksApi, Map.of("config", draft), "Authorization", admin);
            assertEquals(409, missingReferences.status, missingReferences.text);
            assertEquals("CONNECTION_TASK_REFERENCES_REQUIRED", Model.JSON.readTree(missingReferences.text).path("code").asText());
            var inlineAddress = draft.deepCopy();
            ((ObjectNode) inlineAddress.path("source")).put("host", "source.example");
            var rejected = requestJson(server, "POST", tasksApi, Map.of("config", inlineAddress, "bindings", bindings),
                    "Authorization", admin);
            assertEquals(400, rejected.status, rejected.text);
            assertEquals("CONNECTION_TASK_INLINE_ENDPOINT", Model.JSON.readTree(rejected.text).path("code").asText());
            var inlineCredential = draft.deepCopy();
            ((ObjectNode) inlineCredential.path("targets").get(0)).putObject("messaging").put("apiKey", "fixture-key");
            var rejectedCredential = requestJson(server, "POST", tasksApi,
                    Map.of("config", inlineCredential, "bindings", bindings), "Authorization", admin);
            assertEquals(400, rejectedCredential.status, rejectedCredential.text);
            assertEquals("CONNECTION_TASK_INLINE_CREDENTIAL", Model.JSON.readTree(rejectedCredential.text).path("code").asText());
            var created = requestJson(server, "POST", tasksApi, Map.of("config", draft, "bindings", bindings),
                    "Authorization", admin, "X-Request-ID", "fixture_create_reference_task");
            assertEquals(201, created.status, created.text);
            String exportPath = tasksApi + "/reference-pipeline/configuration/export";
            assertEquals(403, request(server, "GET", exportPath,
                    "Authorization", "Bearer " + BrowserSessionsTest.VIEWER).status);
            var exported = request(server, "GET", exportPath, "Authorization", admin);
            assertEquals(200, exported.status, exported.text);
            String yaml = Model.JSON.readTree(exported.text).path("yaml").asText();
            assertFalse(yaml.contains("source.example") || yaml.contains("target.example") || yaml.contains("fixture_"));
            assertFalse(yaml.contains("fixture-capture-password") || yaml.contains("fixture-target-password"));
            assertFalse(yaml.contains("$rivomeshSecret") || yaml.contains("${RIVOMESH_TASK_"));
            var format = new ObjectMapper(new YAMLFactory());
            ObjectNode portable = (ObjectNode) format.readTree(yaml);
            assertEquals(1, portable.path("formatVersion").asInt());
            var pins = portable.path("connectionBindings");
            assertEquals(sourceRevision, pins.path("source").path("revision").asText());
            assertEquals(targetRevision, pins.path("targets").path("warehouse").path("revision").asText());

            portable.put("pipelineId", "reference-copy");
            ((ObjectNode) portable.path("source")).put("serverId", 990002);
            ((ObjectNode) portable.path("targets").get(0).path("mappings")).put("orders", "analytics_copy");
            var imported = requestJson(server, "POST", "/api/tasks", Map.of("yaml", format.writeValueAsString(portable)),
                    "Authorization", admin, "X-Request-ID", "fixture_import_reference_task");
            assertEquals(201, imported.status, imported.text);
            var loaded = request(server, "GET", "/api/tasks/reference-copy/configuration", "Authorization", admin);
            assertEquals(200, loaded.status, loaded.text);
            assertEquals(3307, Model.JSON.readTree(loaded.text).at("/config/source/port").asInt());
            assertFalse(loaded.text.contains("fixture-capture-password") || loaded.text.contains("fixture-target-password"));

            var archive = requestJson(server, "POST", "/api/connections/saved-target/archive",
                    Map.of("expectedRevision", targetRevision), "Authorization", admin);
            assertEquals(200, archive.status, archive.text);
            assertEquals(targetRevision, Model.JSON.readTree(archive.text).path("revision").asText());
            assertTrue(Model.JSON.readTree(archive.text).hasNonNull("archivedAt"));
            assertEquals(200, request(server, "GET", exportPath, "Authorization", admin).status);
            assertEquals(0, Model.JSON.readTree(request(server, "GET", "/api/connections?q=Saved+target",
                    "Authorization", admin).text).path("connections").size());
            assertEquals("saved-target", Model.JSON.readTree(request(server, "GET",
                    "/api/connections?archive=ARCHIVED&q=TARGET&product=POSTGRESQL&role=SINK", "Authorization", admin).text)
                    .path("connections").path(0).path("id").asText());
            var archived = requestJson(server, "POST", "/api/v1/tasks", Map.of("config", draft, "bindings", bindings),
                    "Authorization", admin, "X-Request-ID", "fixture_archive_reference");
            assertEquals(409, archived.status, archived.text);
            assertEquals("CONNECTION_ARCHIVED", Model.JSON.readTree(archived.text).path("code").asText());
            var restored = requestJson(server, "POST", "/api/connections/saved-target/restore",
                    Map.of("expectedRevision", targetRevision), "Authorization", admin);
            assertEquals(200, restored.status, restored.text);
            assertFalse(Model.JSON.readTree(restored.text).has("archivedAt"));

            var edited = requestJson(server, "PUT", "/api/connections/saved-target",
                    Map.of("expectedRevision", targetRevision, "name", "Updated target",
                            "endpoint", "jdbc:postgresql://target.example:5432/warehouse", "username", "fixture_writer"),
                    "Authorization", admin);
            assertEquals(200, edited.status, edited.text);
            var stale = request(server, "GET", exportPath, "Authorization", admin);
            assertEquals(409, stale.status, stale.text);
            assertEquals("CONNECTION_REVISION_CHANGED", Model.JSON.readTree(stale.text).path("code").asText());
        }
    }

    @Test void archiveAndFilteredCursorsPersistWithoutChangingPinnedConnections() throws Exception {
        Path root = directory.resolve("registry");
        String revision;
        try (var registry = new ConnectionRegistry(root, null, null, () -> {})) {
            for (String id : List.of("a-one", "b-two", "c-three", "d-four")) {
                registry.save(null, Model.JSON.valueToTree(Map.of(
                        "id", id, "name", "Finance " + id, "product", "POSTGRESQL",
                        "endpoint", "jdbc:postgresql://finance.example/warehouse", "username", "reader",
                        "credential", "fixture-write-only")));
            }
            revision = (String) registry.get("b-two").get("revision");
            registry.setArchived("b-two", Model.JSON.valueToTree(Map.of("expectedRevision", revision)), true);
        }
        try (var reopened = new ConnectionRegistry(root, null, null, () -> {})) {
            var filters = ConnectionRegistry.Filters.read(Map.of("q", "FINANCE", "product", "POSTGRESQL", "role", "SINK"));
            var first = reopened.page("", 1, filters);
            assertEquals("a-one", first.next());
            var second = reopened.page(first.next(), 1, filters);
            assertEquals("c-three", second.connections().getFirst().get("id"));
            assertEquals("c-three", second.next());
            assertNotNull(reopened.get("b-two").get("archivedAt"));
            assertEquals("fixture-write-only", reopened.binding("b-two", revision).credential());
            assertFalse(reopened.get("b-two").containsValue("fixture-write-only"));
        }
    }

    @Test void legacyMemberFieldsRemainReadableInMixedConnectionPages() throws Exception {
        var root = directory.resolve("legacy-registry");
        try (var registry = new ConnectionRegistry(root, null, null, () -> {})) {
            for (String product : List.of("MYSQL", "POSTGRESQL")) {
                boolean mysql = product.equals("MYSQL");
                String id = mysql ? "legacy-source" : "legacy-target";
                String role = mysql ? "SOURCE" : "SINK";
                registry.save(null, Model.JSON.valueToTree(Map.of("id", id, "name", id, "product", product,
                        "endpoint", mysql ? "jdbc:mysql://source.example:3306" : "jdbc:postgresql://target.example/db",
                        "username", "fixture", "roles", Map.of(role, Map.of()))));

                var cipher = new ControlCipher(Files.readString(root.resolve("registry.key")), "local", "connection-registry");
                String scope = "connections/" + id;
                Path record = root.resolve(id + ".connection");
                var document = Model.JSON.readTree(cipher.open(scope, Files.readString(record)));
                var settings = (ObjectNode) document.path("roles").path(role);
                if (mysql) settings.putObject("mysqlGroup").putArray("additionalMembers").add("standby.example:3306");
                else settings.putNull("mysqlGroup");
                PrivateFiles.write(record, cipher.seal(scope, Model.JSON.writeValueAsString(document))
                        .getBytes(StandardCharsets.US_ASCII));
            }
        }
        try (var registry = new ConnectionRegistry(root, null, null, () -> {})) {
            var first = registry.page("", 1);
            assertEquals("legacy-source", first.next());
            var members = Model.JSON.valueToTree(first.connections().getFirst())
                    .path("roles").path("SOURCE").path("mysqlGroup").path("additionalMembers");
            assertEquals("standby.example:3306", members.get(0).asText());
            var second = registry.page(first.next(), 1);
            assertEquals("legacy-target", second.connections().getFirst().get("id"));
            assertNull(second.next());
            assertFalse(Model.JSON.valueToTree(registry.get("legacy-target")).path("roles").path("SINK").has("mysqlGroup"));
        }
    }

    @Test void taskCreationPinsConnectionRevisionsAndReusesTheCredentialsServerSide() throws Exception {
        var config = new PlatformConfig();
        config.port = 0;
        config.authToken = PlatformTest.TOKEN;
        config.tasksDirectory = directory.resolve("task-files").toString();
        config.dataDirectory = directory.resolve("state").toString();
        String admin = "Bearer " + config.authToken;
        try (var tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(config, tasks)) {
            server.start();
            var source = requestJson(server, "POST", "/api/connections", Map.of(
                    "id","orders-source","name","Orders","product","MYSQL","endpoint","jdbc:mysql://mysql.example:3307",
                    "username","capture", "credential","private-capture-password"), "Authorization", admin);
            var target = requestJson(server, "POST", "/api/connections", Map.of(
                    "id","warehouse","name","Warehouse","product","POSTGRESQL","endpoint","jdbc:postgresql://pg.example:5432/warehouse",
                    "username","writer", "credential","private-target-password"), "Authorization", admin);
            String sourceRevision = Model.JSON.readTree(source.text).path("revision").asText();
            String sinkRevision = Model.JSON.readTree(target.text).path("revision").asText();
            var draft = Map.of("formatVersion",1,"pipelineId","bound-pipeline","nodeId","bound",
                    "source",Map.of("type","MYSQL","clusterId","orders", "serverId", 990001),
                    "databases",List.of("orders"),
                    "targets",List.of(Map.of("id","reporting", "product","POSTGRESQL",
                            "metadataSchema","rivomesh_meta","mappings",Map.of("orders","analytics"))));
            var bindings = Map.of("source", Map.of("id","orders-source","revision",sourceRevision),
                    "targets", Map.of("reporting", Map.of("id","warehouse","revision",sinkRevision)));
            var created = requestJson(server,"POST","/api/tasks",Map.of("config",draft,"bindings",bindings),
                    "Authorization",admin,"X-Request-ID","fixture_pinned_connection_create");
            assertEquals(201,created.status,created.text);
            var loaded = request(server,"GET","/api/tasks/bound-pipeline/configuration","Authorization",admin);
            assertEquals(200,loaded.status,loaded.text);
            var saved = Model.JSON.readTree(loaded.text).path("config");
            assertEquals(sourceRevision,saved.path("connectionBindings").path("source").path("revision").asText());
            assertEquals(3307,saved.path("source").path("port").asInt());
            assertEquals("mysql.example",saved.path("source").path("host").asText());
            assertEquals("capture",saved.path("source").path("username").asText());
            assertTrue(saved.path("source").path("password").isObject());
            assertTrue(saved.path("targets").get(0).path("password").isObject());
            assertFalse(loaded.text.contains("private-capture-password"));
            assertFalse(loaded.text.contains("private-target-password"));
            assertEquals(201,requestJson(server,"POST","/api/tasks",Map.of("config",draft,"bindings",bindings),
                    "Authorization",admin,"X-Request-ID","fixture_pinned_connection_create").status);
        }
    }

    @Test void externalJournalReferenceRetainsTheNamespaceAndUsesTheSinkRole() throws Exception {
        try (var registry = new ConnectionRegistry(directory, null, null, () -> {})) {
            var source = registry.save(null, Model.JSON.valueToTree(Map.of(
                    "id", "capture", "name", "Capture", "product", "MYSQL", "endpoint", "jdbc:mysql://source.example",
                    "username", "reader", "credential", "fixture-source-password")));
            var warehouse = registry.save(null, Model.JSON.valueToTree(Map.of(
                    "id", "warehouse", "name", "Warehouse", "product", "POSTGRESQL",
                    "endpoint", "jdbc:postgresql://warehouse.example/sync", "username", "journal_writer",
                    "credential", "fixture-journal-password", "roles", Map.of("SINK", Map.of()))));
            var sourcePin = Map.of("id", "capture", "revision", source.get("revision"));
            var warehousePin = Map.of("id", "warehouse", "revision", warehouse.get("revision"));
            ObjectNode draft = Model.JSON.valueToTree(Map.of("formatVersion", 1, "pipelineId", "referenced-journal",
                    "nodeId", "bound", "source", Map.of("type", "MYSQL", "clusterId", "orders", "serverId", 990003),
                    "databases", List.of("orders"), "targets", List.of(Map.of("id", "warehouse", "product", "POSTGRESQL",
                            "metadataSchema", "rivomesh_meta", "mappings", Map.of("orders", "analytics"))),
                    "journal", Map.of("mode", "EXTERNAL", "namespace", "event_log")));
            ObjectNode pins = Model.JSON.valueToTree(Map.of("source", sourcePin, "targets", Map.of("warehouse", warehousePin)));
            var missingJournal = assertThrows(TaskService.Conflict.class,
                    () -> ConnectionTaskBindings.materializeReferences(draft, pins, registry));
            assertEquals("CONNECTION_TASK_REFERENCES_REQUIRED", missingJournal.getMessage());
            pins.set("journal", Model.JSON.valueToTree(warehousePin));
            var materialized = ConnectionTaskBindings.materializeReferences(draft, pins, registry);
            assertEquals("journal_writer", materialized.at("/journal/username").asText());
            assertEquals("fixture-journal-password", materialized.at("/journal/password").asText());
            assertEquals("event_log", materialized.at("/journal/namespace").asText());
            String yaml = ConfigurationDocuments.referenceYaml(materialized, registry);
            assertFalse(yaml.contains("fixture-") || yaml.contains("journal_writer") || yaml.contains("warehouse.example"));
            var exported = new ObjectMapper(new YAMLFactory()).readTree(yaml);
            assertEquals("warehouse", exported.at("/connectionBindings/journal/id").asText());
            assertEquals("SINK", exported.at("/connectionBindings/journal/role").asText());
            assertEquals("event_log", exported.at("/journal/namespace").asText());
        }
    }

    @Test void httpRegistryKeepsCredentialsPrivateAcrossEditsAndRestart() throws Exception {
        var config = new PlatformConfig();
        config.port = 0;
        config.authToken = PlatformTest.TOKEN;
        config.tasksDirectory = directory.resolve("tasks").toString();
        config.dataDirectory = directory.resolve("data").toString();
        config.users.add(PlatformTest.user("viewer", PlatformConfig.Role.VIEWER, BrowserSessionsTest.VIEWER));
        String admin = "Bearer " + config.authToken;
        String secret = "fixture-connection-private-credential";
        String revision;
        try (var tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(config, tasks)) {
            server.start();
            assertEquals(403, request(server, "GET", "/api/connections", "Authorization",
                    "Bearer " + BrowserSessionsTest.VIEWER).status);
            var created = requestJson(server, "POST", "/api/connections", Map.of(
                    "id", "warehouse-mysql", "name", "Warehouse", "product", "MYSQL",
                    "endpoint", "jdbc:mysql://mysql.example:3306", "username", "reader", "credential", secret
            ), "Authorization", admin);
            assertEquals(201, created.status, created.text);
            var connection = Model.JSON.readTree(created.text);
            assertEquals("UNTESTED", connection.path("status").asText());
            assertTrue(connection.path("credentialConfigured").asBoolean());
            assertFalse(created.text.contains(secret));
            assertFalse(Files.readString(directory.resolve("data/connections/warehouse-mysql.connection")).contains(secret));
            revision = connection.path("revision").asText();
            var rejected = requestJson(server, "PUT", "/api/connections/warehouse-mysql", Map.of(
                    "expectedRevision", revision, "name", "Warehouse", "username", "reader",
                    "endpoint", "jdbc:mysql://another.example:3306"
            ), "Authorization", admin);
            assertEquals(409, rejected.status);
            assertEquals("CONNECTION_REENTER_CREDENTIAL", Model.JSON.readTree(rejected.text).path("code").asText());

            var changed = requestJson(server, "PUT", "/api/connections/warehouse-mysql", Map.of(
                    "expectedRevision", revision, "name", "Warehouse read-only", "username", "reader",
                    "endpoint", "jdbc:mysql://mysql.example:3306"
            ), "Authorization", admin);
            assertEquals(200, changed.status, changed.text);
            assertNotEquals(revision, Model.JSON.readTree(changed.text).path("revision").asText());
            assertTrue(Model.JSON.readTree(changed.text).path("credentialConfigured").asBoolean());
            assertEquals(400, requestJson(server, "POST", "/api/connections", Map.of(
                    "id", "inline", "name", "Inline", "product", "MYSQL",
                    "endpoint", "jdbc:mysql://user:unused@mysql.example:3306"
            ), "Authorization", admin).status);
            assertEquals(400, requestJson(server, "POST", "/api/connections", Map.of(
                    "id", "oracle-no-service", "name", "Oracle", "product", "ORACLE",
                    "endpoint", "jdbc:oracle:thin:@//oracle.example:1521"
            ), "Authorization", admin).status);
            assertEquals(201, requestJson(server, "POST", "/api/connections", Map.of(
                    "id", "analytics-oracle", "name", "Oracle SID", "product", "ORACLE",
                    "endpoint", "jdbc:oracle:thin:@oracle.example:1521:ORCL"
            ), "Authorization", admin).status);
            String failedEndpoint = "/api/connections/unreachable";
            var candidate = requestJson(server, "POST", "/api/connections", Map.of(
                    "id", "unreachable", "name", "PostgreSQL probe", "product", "POSTGRESQL",
                    "endpoint", "jdbc:postgresql://127.0.0.1:1/test?connectTimeout=1"
            ), "Authorization", admin);
            String candidateRevision = Model.JSON.readTree(candidate.text).path("revision").asText();
            var tested = requestJson(server, "POST", failedEndpoint + "/test",
                    Map.of("expectedRevision", candidateRevision), "Authorization", admin);
            assertEquals(200, tested.status, tested.text);
            var failure = Model.JSON.readTree(tested.text);
            assertEquals("FAILED", failure.path("status").asText());
            assertEquals("CONNECTION_NETWORK_UNAVAILABLE", failure.path("lastTest").path("code").asText());
            assertEquals("local", failure.path("lastTest").path("nodeId").asText());
            assertEquals(candidateRevision, failure.path("lastTest").path("revision").asText());
        }
        try (var tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(config, tasks)) {
            server.start();
            var first = Model.JSON.readTree(request(server, "GET", "/api/connections?limit=1",
                    "Authorization", admin).text);
            assertEquals("analytics-oracle", first.path("next").asText());
            var second = request(server, "GET", "/api/connections?limit=1&after=analytics-oracle",
                    "Authorization", admin);
            assertEquals(200, second.status, second.text);
            var page = Model.JSON.readTree(second.text);
            assertEquals("unreachable", page.path("next").asText());
            assertEquals("FAILED", page.path("connections").get(0).path("status").asText());
            var finalPage = request(server, "GET", "/api/connections?limit=1&after=unreachable", "Authorization", admin);
            var persisted = Model.JSON.readTree(finalPage.text).path("connections").get(0);
            assertEquals("Warehouse read-only", persisted.path("name").asText());
            assertTrue(persisted.path("credentialConfigured").asBoolean());
            assertFalse(second.text.contains(secret));
        }
    }
}
