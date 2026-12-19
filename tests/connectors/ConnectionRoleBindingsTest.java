package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.Model;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.cdc.CatalogSnapshots;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static io.github.rivomesh.platform.ConnectionRegistry.Role.SINK;
import static io.github.rivomesh.platform.ConnectionRegistry.Role.SOURCE;
import static org.junit.jupiter.api.Assertions.*;

class ConnectionRoleBindingsTest {
    @TempDir Path directory;

    @Test void clickHouseJdbcClusterCanBeSavedForWorkspaceUse() throws Exception {
        try (var registry = new ConnectionRegistry(directory,null,null,()->{})) {
            var input = io.github.rivomesh.Model.JSON.createObjectNode().put("id","reports").put("name","Reports")
                    .put("product","CLICKHOUSE").put("username","reporter").put("credential","test-password")
                    .put("endpoint","jdbc:clickhouse://a:21426,b:21426/my_db?ssl=true&sslmode=none");
            input.putObject("roles");
            assertNotNull(registry.save(null,input).get("revision"));
        }
    }

    @Test void connectionFormsFollowTheInstalledConnectorAndRoleContracts() {
        var products = Model.JSON.valueToTree(ConnectionRegistry.products());
        var auth = new java.util.HashMap<String,String>();
        for (var product : products) {
            String id = product.path("id").asText();
            var form = product.path("connectionForm");
            var fields = form.path("roleFields");
            auth.put(id,form.path("authentication").asText());
            assertFalse(auth.get(id).isBlank(),id);
            var policy = form.path("loginFields");
            assertEquals(1, policy.path("version").asInt(), id);
            assertEquals(!java.util.Set.of("NONE", "TOKEN", "API_KEY").contains(auth.get(id)),
                    policy.required("username").booleanValue(), id);
            assertEquals(!auth.get(id).equals("NONE"), policy.required("secret").booleanValue(), id);
            assertEquals(java.util.Set.of("SASL", "PASSWORD_REQUIRED").contains(auth.get(id)),
                    policy.required("required").booleanValue(), id);
            assertEquals(auth.get(id).equals("ACCESS_KEY_PAIR"), policy.required("paired").booleanValue(), id);
            for (var role : product.path("roles")) {
                String name = role.path("role").asText();
                if (name.equals("SQL")) continue;
                assertTrue(fields.path(name).isArray(),id+" "+name);
                if (product.at("/productDetails/category").asText().equals("MESSAGING"))
                    assertTrue(fields.path(name).isEmpty(),id);
                if (!product.path("connectionProbe").asText().equals("LOCAL_JDBC"))
                    assertFalse(fields.path(name).toString().contains("\"database\""),id);
            }
        }
        assertEquals("TOKEN",auth.get("PULSAR"));
        assertEquals("API_KEY",auth.get("QDRANT"));
        assertEquals("NONE",auth.get("PARQUET"));
        assertEquals("SASL",auth.get("KAFKA"));
        assertEquals("PASSWORD_OR_TOKEN",auth.get("NATS_JETSTREAM"));
        assertEquals("PASSWORD_REQUIRED",auth.get("RABBITMQ_STREAM"));
        assertTrue(ConnectionRegistry.standardRoleFields("MYSQL",ConnectionRegistry.Role.SOURCE).contains("database"));
        assertTrue(ConnectionRegistry.standardRoleFields("POSTGRESQL",ConnectionRegistry.Role.SINK).contains("businessSchema"));
    }

    @Test void catalogueProductsSaveAndReloadTheirDeclaredRolesWithWriteOnlyCredentials() throws Exception {
        var endpoints = new java.util.LinkedHashMap<>(Map.ofEntries(
                Map.entry("MYSQL", "jdbc:mysql://db.example"), Map.entry("POSTGRESQL", "jdbc:postgresql://db.example/app"),
                Map.entry("POLARDB", "jdbc:mysql://primary.example:3306/app"), Map.entry("MARIADB", "jdbc:mysql://db.example:3306/app"),
                Map.entry("PERCONA_SERVER", "jdbc:mysql://db.example:3306/app"), Map.entry("TIDB", "jdbc:mysql://db.example:4000/app"),
                Map.entry("ORACLE", "jdbc:oracle:thin:@//db.example:1521/app"), Map.entry("SQLSERVER", "jdbc:sqlserver://db.example;databaseName=app"),
                Map.entry("OPENGAUSS", "jdbc:postgresql://db.example/app"), Map.entry("GAUSSDB", "jdbc:postgresql://db.example/app"),
                Map.entry("KINGBASE", "jdbc:kingbase8://db.example/app"), Map.entry("DM", "jdbc:dm://db.example:5236"),
                Map.entry("IBM_DB2", "jdbc:db2://db.example:50001/APPDB:sslConnection=true;"),
                Map.entry("OCEANBASE", "jdbc:mysql://db.example:2881/app"),
                Map.entry("GBASE_8C", "jdbc:gbase8c://db.example/app"), Map.entry("GBASE_8S", "jdbc:gbasedbt-sqli://db.example/app")));
        for (String product : JdbcWorkspaces.products()) {
            if (JdbcWorkspaces.sqlRoleStatus(product) != null)
                endpoints.putIfAbsent(product, JdbcWorkspaces.profile(product).endpointExample());
        }
        for (var profile : EndpointJdbcCatalog.profiles())
            endpoints.put(profile.product(), "jdbc:" + profile.scheme() + "://db.example:2003/app");
        endpoints.putAll(MessageConnectionFixtures.endpoints());
        for (var profile : io.github.rivomesh.cdc.AnalyticalConnectionV1.profiles())
            endpoints.put(profile.product(), profile.endpointPrefix() + "db.example/app");
        for (String product : io.github.rivomesh.cdc.NativeSnapshots.legacyProducts()) {
            var profile = io.github.rivomesh.cdc.NativeSnapshotV1.product(product);
            endpoints.putIfAbsent(product, profile.jdbcWorkspaceDriver() == null
                    ? "https://db.example:8080" : "jdbc:postgresql://db.example/app");
        }
        io.github.rivomesh.cdc.NativeSnapshots.entries().forEach(provider ->
                endpoints.put(provider.profile().product(), provider.consoleHints().endpointExample()));
        for (String product : CatalogSnapshots.catalogProducts()) {
            var provider = CatalogSnapshots.find(product);
            var hints = provider == null ? null : provider.consoleHints();
            var profile = CatalogSnapshots.connectionProfile(product);
            endpoints.put(product, hints == null ? profile.endpointPrefix() + "db.example" : hints.endpointExample());
        }
        for (String product : io.github.rivomesh.cdc.StatefulTargets.entries()) {
            var profile = io.github.rivomesh.cdc.DataWorkspaces.require(product).consoleProfile();
            if (profile != null) endpoints.put(product, profile.hints().endpointExample());
        }
        io.github.rivomesh.cdc.MessageConnectorV1.providerCatalogProducts().forEach(product -> {
            var destination = io.github.rivomesh.cdc.MessageConnectorV1.destination(product);
            if (destination != null) endpoints.put(product, destination.schemes().getLast() + "://broker.example");
        });
        io.github.rivomesh.cdc.SnapshotFiles.entries().forEach(entry ->
                endpoints.put(entry.profile().product(), entry.profile().endpointExample()));
        try (var registry = registry()) {
            var products = ConnectionRegistry.products();
            assertEquals(endpoints.keySet(), products.stream().map(row -> row.get("id")).collect(java.util.stream.Collectors.toSet()));
            for (var product : Model.JSON.valueToTree(products)) {
                String id = product.path("id").asText();
                String key = id.toLowerCase(java.util.Locale.ROOT).replace('_', '-');
                var request = Model.JSON.createObjectNode().put("id", key).put("name", id)
                        .put("product", id).put("endpoint", endpoints.get(id));
                request.put("credential", "fixture-private-shared");
                var roles = request.putObject("roles");
                for (var capability : product.path("roles")) {
                    String role = capability.path("role").asText();
                    roles.putObject(role);
                }
                MessageConnectionFixtures.customize(request, product);
                if (List.of("MYSQL", "POSTGRESQL", "ORACLE", "SQLSERVER").contains(id))
                    ((ObjectNode) roles.path("SOURCE")).put("database", "app");
                if (product.has("providerProblem")) {
                    String code = CatalogSnapshots.hasCatalogProfile(id)
                            ? "CATALOG_SNAPSHOT_PROVIDER_NOT_INSTALLED" : "NATIVE_SNAPSHOT_PROVIDER_NOT_INSTALLED";
                    assertEquals(code, product.path("providerProblem").asText(), id);
                    assertEquals("UNAVAILABLE", product.path("connectionProbe").asText(), id);
                    assertEquals("UNAVAILABLE", product.path("connectionExplorer").asText(), id);
                    var missing = assertThrows(IllegalArgumentException.class, () -> registry.save(null, request), id);
                    assertEquals(code, missing.getMessage(), id);
                    continue;
                }
                var profile = CatalogSnapshots.connectionProfile(id);
                if (profile != null) {
                    var descriptor = product.path("catalogSnapshot");
                    assertEquals(id, descriptor.path("product").asText());
                    assertEquals(profile.browseProfile(), descriptor.path("browseProfile").asText());
                    assertEquals(profile.endpointPrefix(), descriptor.path("endpointPrefix").asText());
                    assertEquals(profile.browseProfile(), product.path("connectionExplorer").asText());
                }
                var saved = registry.save(null, request);
                assertEquals(saved, registry.get(key), id);
                assertEquals("UNTESTED", saved.get("status"), id);
                assertEquals(roles.size(), ((Map<?, ?>) saved.get("roles")).size(), id);
                assertFalse(Model.JSON.writeValueAsString(saved).contains("fixture-private-"), id);
            }
        }
    }

    @Test void endpointBoundJdbcCatalogsRequireAnExplicitDatabaseAndUseOnlyTheSqlRole() {
        for (var profile : EndpointJdbcCatalog.profiles()) {
            String product = profile.product(), endpoint = "jdbc:" + profile.scheme() + "://db.example:2003";
            assertEquals("APP", EndpointJdbcCatalog.database(product, endpoint + "/APP"));
            assertEquals("CONNECTION_ENDPOINT_UNSUPPORTED", assertThrows(IllegalArgumentException.class,
                    () -> EndpointJdbcCatalog.database(product, endpoint + "/")).getMessage());
            assertThrows(IllegalArgumentException.class, () -> EndpointJdbcCatalog.database(product, endpoint + "/APP?ssl=true"));
            assertTrue(NativeSqlWorkspace.supports(product));
            assertFalse(ConnectionExplorer.previewSupported(product));
            var published = ConnectionRegistry.products().stream().filter(row -> product.equals(row.get("id"))).findFirst().orElseThrow();
            assertEquals(List.of(Map.of("role", "SQL", "status", profile.sqlStatus())), published.get("roles"));
        }
    }

    @Test void db2WorkspaceCredentialsCannotBeUsedAsSyncCredentialsOrTravelInTheUrl() throws Exception {
        try (var registry = registry()) {
            var request = object("""
                    {"id":"db2-sql","name":"Db2 workspace","product":"IBM_DB2","username":"workspace",
                     "endpoint":"jdbc:db2://db.example:50000/APPDB","roles":{"SQL":{}}}
                    """);
            String revision = registry.save(null, request).get("revision").toString();
            var workspace = registry.binding("db2-sql", revision);
            request.put("id", "db2-auto").putObject("roles");
            var auto = registry.save(null, request);
            var automatic = registry.binding("db2-auto", auto.get("revision").toString());
            assertEquals(workspace.roles(), automatic.roles());
            for (var role : java.util.List.of(SOURCE, SINK)) {
                assertThrows(TaskService.Conflict.class, () -> workspace.roleSettings(role));
            }
            request.put("id", "db2-unsafe").put("endpoint", "jdbc:db2://db.example:50000/APPDB:sslConnection=true;user=app;");
            assertEquals("CONNECTION_ENDPOINT_INVALID", assertThrows(IllegalArgumentException.class,
                    () -> registry.save(null, request)).getMessage());
        }
    }

    @Test void db2SavedSourceTargetAndJournalSelectTheirPinnedCredentials() throws Exception {
        try (var registry = registry()) {
            String source = registry.save(null, object("""
                    {"id":"db2-source","name":"Db2 source","product":"IBM_DB2","endpoint":"jdbc:db2://db.example:50000/APPDB",
                     "username":"snapshot_reader","credential":"fixture-source","roles":{"SOURCE":{}}}
                    """)).get("revision").toString();
            String target = registry.save(null, object("""
                    {"id":"db2-target","name":"Db2 target","product":"IBM_DB2","endpoint":"jdbc:db2://db.example:50000/DESTDB",
                     "username":"sink_writer","credential":"fixture-target","roles":{"SINK":{}}}
                    """)).get("revision").toString();
            String journal = registry.save(null, object("""
                    {"id":"db2-log","name":"Db2 log","product":"IBM_DB2","endpoint":"jdbc:db2://db.example:50001/LOGDB:sslConnection=true;",
                     "username":"journal_writer","credential":"fixture-log","roles":{"SINK":{}}}
                    """)).get("revision").toString();
            var task = object("""
                    {"formatVersion":1,"source":{"type":"IBM_DB2","database":"APPDB"},"databases":["SALES"],
                     "targets":[{"id":"warehouse","product":"IBM_DB2"}],
                     "journal":{"mode":"EXTERNAL","product":"IBM_DB2","namespace":"SYNC_LOG"}}
                    """);
            var pins = Model.JSON.valueToTree(Map.of(
                    "source", Map.of("id", "db2-source", "revision", source),
                    "targets", Map.of("warehouse", Map.of("id", "db2-target", "revision", target)),
                    "journal", Map.of("id", "db2-log", "revision", journal)));
            var bound = ConnectionTaskBindings.materialize(task, pins, registry);
            assertEquals("jdbc:db2://db.example:50000/APPDB", bound.at("/source/db2/url").asText());
            assertEquals("snapshot_reader", bound.at("/source/username").asText());
            assertEquals("sink_writer", bound.at("/targets/0/username").asText());
            assertEquals("journal_writer", bound.at("/journal/username").asText());
            assertEquals("fixture-log", bound.at("/journal/password").asText());
            assertEquals(journal, bound.at("/connectionBindings/journal/revision").asText());
        }
    }

    @Test void strictOracleTcpsCanBeSavedForSourceAndDestinationPipelines() throws Exception {
        String endpoint = "jdbc:oracle:thin:@tcps://adb-free.example:1521/app_service"
                + "?ssl_server_dn_match=true&oracle.net.ssl_allow_weak_dn_match=false";
        try (var registry = registry()) {
            var input = object("""
                    {"id":"oracle-tls","name":"Oracle TLS","product":"ORACLE","username":"WRITER","roles":{"SINK":{}}}
                    """).put("endpoint", endpoint);
            var saved = registry.save(null, input);
            assertEquals(endpoint, saved.get("endpoint"));
            input.put("id", "oracle-tls-source").putObject("roles").putObject("SOURCE");
            assertEquals(endpoint, registry.save(null, input).get("endpoint"));
        }
        var task = object("""
                {"formatVersion":1,"pipelineId":"oracle-tcps","nodeId":"local-test","databases":["sales"],
                 "source":{"type":"MYSQL","username":"reader","clusterId":"source","serverId":910200},
                 "targets":[{"id":"writer","product":"ORACLE","username":"WRITER",
                    "metadataSchema":"RM_META","mappings":{"sales":"SALES_COPY"}}]}
                """);
        ((ObjectNode) task.path("targets").get(0)).put("url", endpoint);
        assertEquals(endpoint, PipelineConfig.parse(task.toString(), directory).targets.getFirst().url);
    }

    @Test void savedIdentityMigrationRemovesOnlyRedundantValues() throws Exception {
        try (var registry = registry()) {
            var saved = registry.save(null,object("""
                    {"id":"login","name":"Login","product":"MYSQL","endpoint":"jdbc:mysql://db.example:3306",
                     "username":"shared","credential":"fixture","roles":{"SOURCE":{},"SINK":{}}}
                    """));
            var definition = registry.binding("login",saved.get("revision").toString());
            var stored = object(SavedConnectionV1.encode(definition));
            var role = (ObjectNode) stored.at("/roles/SOURCE");
            assertFalse(role.has("username") || role.has("credential"));
            role.put("username","shared").put("credential","fixture");
            assertEquals(definition,SavedConnectionV1.decode("login",stored.toString()));
            role.put("credential","different");
            assertThrows(java.io.IOException.class,() -> SavedConnectionV1.decode("login",stored.toString()));
            role.putNull("credential").put("username","other");
            assertThrows(java.io.IOException.class,() -> SavedConnectionV1.decode("login",stored.toString()));
        }
    }

    @Test void connectionCredentialAndDatabaseScopesSurviveRestartWithoutExposingSecrets() throws Exception {
        String revision;
        try (var registry = registry()) {
            var created = registry.save(null, object("""
                    {"id":"orders","name":"Orders","product":"MYSQL","endpoint":"jdbc:mysql://db.example:3306",
                      "username":"team","credential":"team-password","roles":{
                        "SOURCE":{"database":"sales"},
                        "SINK":{"businessSchema":"new sales","managementSchema":"receipts"}}}
                    """));
            JsonNode view = Model.JSON.valueToTree(created);
            revision = view.path("revision").asText();
            assertEquals("team", view.path("username").asText());
            assertEquals("sales", view.at("/roles/SOURCE/database").asText());
            assertTrue(view.path("credentialConfigured").asBoolean());
            assertTrue(view.at("/roles/SOURCE/username").isMissingNode());
            assertTrue(view.at("/roles/SINK/credentialOverride").isMissingNode());
            assertTrue(view.at("/roles/SINK/username").isMissingNode());
            assertFalse(view.toString().contains("team-password"));
            assertFalse(Files.readString(directory.resolve("orders.connection")).contains("team-password"));
        }
        try (var registry = registry()) {
            var definition = registry.binding("orders", revision);
            assertEquals("team-password", definition.credential());
            assertEquals("new sales", definition.roleSettings(SINK).businessSchema());
            var revised = registry.save("orders", update(revision));
            var stored = registry.binding("orders", revised.get("revision").toString());
            assertEquals("team-password", stored.credential());
            assertEquals("receipts", stored.roleSettings(SINK).managementSchema());
        }
    }

    @Test void roleSettingsHaveExplicitResetsAndCannotMoveAnExistingPasswordToANewLogin() throws Exception {
        try (var registry = registry()) {
            var initial = registry.save(null, object("""
                    {"id":"orders","name":"Orders","product":"MYSQL","endpoint":"jdbc:mysql://db.example:3306",
                      "username":"team","credential":"team-password",
                      "roles":{"SOURCE":{"database":"sales"}}}
                    """));
            String revision = initial.get("revision").toString();
            var invalid = update(revision);
            invalid.putObject("roles").putObject("SOURCE").put("username","other").put("credential","secret");
            assertThrows(IllegalArgumentException.class, () -> registry.save("orders", invalid));
            var changedAccount = update(revision).put("username", "other-capture");
            assertEquals("CONNECTION_REENTER_CREDENTIAL", assertThrows(TaskService.Conflict.class,
                    () -> registry.save("orders", changedAccount)).getMessage());

            var changedEndpoint = update(revision).put("endpoint", "jdbc:mysql://other.example:3306");
            assertEquals("CONNECTION_REENTER_CREDENTIAL", assertThrows(TaskService.Conflict.class,
                    () -> registry.save("orders", changedEndpoint)).getMessage());

            var reset = update(revision);
            reset.putObject("roles").putObject("SOURCE").putNull("database");
            var saved = registry.save("orders", reset);
            var connection = registry.binding("orders", saved.get("revision").toString());
            assertEquals("team", connection.username());
            assertEquals("team-password", connection.credential());
            assertNull(connection.roleSettings(SOURCE).database());
            assertEquals("CONNECTION_ROLE_DISABLED", assertThrows(TaskService.Conflict.class,
                    () -> connection.roleSettings(SINK)).getMessage());
        }
    }

    @Test void taskBindingRecordsItsRoleAndOnlyFillsMissingTargetScopes() throws Exception {
        try (var registry = registry()) {
            String revision = registry.save(null, object("""
                    {"id":"orders","name":"Orders","product":"MYSQL","endpoint":"jdbc:mysql://db.example:3306",
                      "username":"base","credential":"shared-password","roles":{"SOURCE":{
                      "database":"another_database"},"SINK":{
                      "businessSchema":"target_scope","managementSchema":"receipt_scope"}}}
                    """)).get("revision").toString();
            JsonNode bindings = Model.JSON.valueToTree(Map.of("source", Map.of("id", "orders", "revision", revision),
                    "targets", Map.of("target", Map.of("id", "orders", "revision", revision, "role", "SINK"))));
            ObjectNode task = object("""
                    {"formatVersion":1,"source":{"type":"MYSQL"},"databases":["sales"],
                     "targets":[{"id":"target","product":"MYSQL"}]}
                    """);
            var resolved = ConnectionTaskBindings.materialize(task, bindings, registry);
            assertEquals("base", resolved.at("/source/username").asText());
            assertEquals("shared-password", resolved.at("/source/password").asText());
            assertTrue(resolved.at("/source/database").isMissingNode());
            assertEquals("base", resolved.at("/targets/0/username").asText());
            assertEquals("shared-password", resolved.at("/targets/0/password").asText());
            assertEquals("target_scope", resolved.at("/targets/0/mappings/sales").asText());
            assertEquals("receipt_scope", resolved.at("/targets/0/metadataSchema").asText());
            assertEquals("SOURCE", resolved.at("/connectionBindings/source/role").asText());
            assertEquals("SINK", resolved.at("/connectionBindings/targets/target/role").asText());
            assertFalse(resolved.path("connectionBindings").toString().contains("password"));

            var entry = (ObjectNode) task.at("/targets/0");
            entry.put("metadataSchema", "explicit_receipts").putObject("mappings").put("sales", "explicit_namespace");
            var withExplicit = ConnectionTaskBindings.materialize(task, bindings, registry);
            assertEquals("explicit_namespace", withExplicit.at("/targets/0/mappings/sales").asText());
            assertEquals("explicit_receipts", withExplicit.at("/targets/0/metadataSchema").asText());

            var invalidRole = bindings.deepCopy();
            ((ObjectNode) invalidRole.at("/targets/target")).put("role", "SOURCE");
            assertEquals("CONNECTION_BINDING_ROLE_MISMATCH", assertThrows(TaskService.Conflict.class,
                    () -> ConnectionTaskBindings.materialize(task, invalidRole, registry)).getMessage());

            var sourceOnly = update(revision).put("username","base");
            sourceOnly.putObject("roles").putObject("SOURCE");
            String latest = registry.save("orders", sourceOnly).get("revision").toString();
            var freshTargets = Model.JSON.valueToTree(Map.of("targets", Map.of("target", Map.of("id", "orders", "revision", latest))));
            assertEquals("CONNECTION_ROLE_DISABLED", assertThrows(TaskService.Conflict.class,
                    () -> ConnectionTaskBindings.materialize(task, freshTargets, registry)).getMessage());
        }
    }

    @Test void kingbaseJournalUsesItsSavedDestinationCredentials() throws Exception {
        try (var registry = registry()) {
            String revision = registry.save(null, object("""
                    {"id":"kingbase-log","name":"Kingbase log","product":"KINGBASE","endpoint":"jdbc:kingbase8://db.example:54321/logs",
                     "username":"journal_writer","credential":"fixture-journal-secret","roles":{"SINK":{}}}
                    """)).get("revision").toString();
            var task = object("""
                    {"formatVersion":1,"source":{"type":"MYSQL"},"databases":["sales"],"targets":[{"id":"warehouse","product":"POSTGRESQL"}],
                     "journal":{"mode":"EXTERNAL","product":"KINGBASE","namespace":"sync_log"}}
                    """);
            var bindings = Model.JSON.valueToTree(Map.of("journal", Map.of("id", "kingbase-log", "revision", revision)));
            var result = ConnectionTaskBindings.materialize(task, bindings, registry);
            assertEquals("jdbc:kingbase8://db.example:54321/logs", result.at("/journal/url").asText());
            assertEquals("journal_writer", result.at("/journal/username").asText());
            assertEquals("fixture-journal-secret", result.at("/journal/password").asText());
            assertEquals(revision, result.at("/connectionBindings/journal/revision").asText());
        }
    }

    @Test void unifiedGaussDbKeepsLegacyBindingsAndUsesSeparateRoles() throws Exception {
        JsonNode products = Model.JSON.valueToTree(ConnectionRegistry.products());
        var byId = new java.util.HashMap<String, JsonNode>();
        for (JsonNode product : products) assertNull(byId.put(product.path("id").asText(), product));
        assertEquals(2, byId.get("GAUSSDB").path("roles").size());
        assertEquals("LOCAL_JDBC", byId.get("GAUSSDB").path("connectionProbe").asText());
        assertFalse(byId.containsKey("GAUSSDB_DEVELOPER"));
        assertEquals("AVAILABLE", byId.get("OPENGAUSS").at("/roles/0/status").asText());
        try (var registry = registry()) {
            var saved = registry.save(null, object("""
                    {"id":"gauss","name":"GaussDB","product":"GAUSSDB_DEVELOPER","username":"writer",
                     "endpoint":"jdbc:postgresql://gauss.example:5432/gauss","roles":{"SINK":{}}}
                    """));
            assertEquals("GAUSSDB", saved.get("product"));
            var task = object("""
                    {"formatVersion":1,"targets":[{"id":"target","product":"GAUSSDB_DEVELOPER"}],
                     "journal":{"mode":"EXTERNAL","product":"GAUSSDB_DEVELOPER"}}
                    """);
            var pin = Map.of("id", "gauss", "revision", saved.get("revision"));
            var bindings = Model.JSON.valueToTree(Map.of("targets", Map.of("target", pin), "journal", pin));
            var bound = ConnectionTaskBindings.materialize(task, bindings, registry);
            assertEquals("GAUSSDB", bound.at("/targets/0/product").asText());
            assertEquals("GAUSSDB", bound.at("/journal/product").asText());
        }
    }

    @Test void preflightReturnsSanitizedRoleScopedEvidenceWithoutUpdatingTheConnection() throws Exception {
        try (var registry = registry()) {
            var created = registry.save(null, object("""
                    {"id":"pg","name":"PostgreSQL","product":"POSTGRESQL","endpoint":"jdbc:postgresql://127.0.0.1:1/private?connectTimeout=1",
                     "username":"capture","credential":"role-secret","roles":{"SOURCE":{"database":"private"}}}
                    """));
            String revision = created.get("revision").toString();
            var result = registry.preflight("pg", Model.JSON.valueToTree(Map.of("role", "SOURCE", "expectedRevision", revision)), "node-a");
            JsonNode view = Model.JSON.valueToTree(result);
            assertEquals("SOURCE", view.path("role").asText());
            assertEquals("node-a", view.path("nodeId").asText());
            assertEquals(revision, view.path("revision").asText());
            assertEquals("LOGIN", view.at("/checks/0/id").asText());
            assertEquals("CONNECTION_NETWORK_UNAVAILABLE", view.at("/checks/0/evidence").asText());
            assertFalse(view.toString().contains("role-secret"));
            assertFalse(view.toString().contains("127.0.0.1"));
            assertEquals("UNTESTED", registry.get("pg").get("status"));
            assertEquals("CONNECTION_ROLE_DISABLED", assertThrows(TaskService.Conflict.class,
                    () -> registry.preflight("pg", Model.JSON.valueToTree(Map.of("role", "SINK", "expectedRevision", revision)), "node-a"))
                    .getMessage());
        }
    }

    @Test void legacyGaussBindingRequiresTheSameExplicitDatabaseAndFreshNativeVerification() throws Exception {
        try (var registry = registry()) {
            String endpoint = "jdbc:postgresql://127.0.0.1:1/current?connectTimeout=1";
            var saved = saveOpenGauss(registry, "current", endpoint);
            var requested = sinkBinding("current", saved.get("revision").toString());
            var task = object("""
                    {"formatVersion":1,"targets":[{"id":"target","product":"GAUSS","metadataSchema":"receipts",
                     "mappings":{"source":"destination"}}]}
                    """);
            var target = (ObjectNode) task.path("targets").get(0);
            target.put("url", endpoint.replace("/current", "/other"));
            assertEquals("CONNECTION_GAUSS_ENDPOINT_CHANGED", assertThrows(TaskService.Conflict.class,
                    () -> ConnectionTaskBindings.rebind(task, requested, registry)).getMessage());

            target.put("url", endpoint);
            var stale = sinkBinding("current", "old-revision");
            assertEquals("CONNECTION_REVISION_CHANGED", assertThrows(TaskService.Conflict.class,
                    () -> ConnectionTaskBindings.rebind(task, stale, registry)).getMessage());
            assertEquals("CONNECTION_NETWORK_UNAVAILABLE", assertThrows(TaskService.Conflict.class,
                    () -> ConnectionTaskBindings.rebind(task, requested, registry)).getMessage());
            assertEquals("GAUSS", target.path("product").asText());
            assertFalse(task.has("connectionBindings"));
            assertEquals("UNTESTED", registry.get("current").get("status"));

            String implicit = "jdbc:postgresql://127.0.0.1:1/";
            var implicitConnection = saveOpenGauss(registry, "implicit", implicit);
            target.put("url", implicit);
            assertEquals("CONNECTION_GAUSS_DATABASE_REQUIRED", assertThrows(TaskService.Conflict.class,
                    () -> ConnectionTaskBindings.rebind(task, sinkBinding("implicit", implicitConnection.get("revision").toString()),
                            registry)).getMessage());
        }
    }

    private static Map<String, Object> saveOpenGauss(ConnectionRegistry registry, String id, String endpoint) throws Exception {
        return registry.save(null, object("""
                {"name":"Known openGauss","product":"OPENGAUSS","username":"writer", "credential":"private","roles":{"SINK":{}}}
                """).put("id", id).put("endpoint", endpoint));
    }

    private static JsonNode sinkBinding(String id, String revision) {
        return Model.JSON.valueToTree(Map.of("targets", Map.of("target", Map.of("id", id, "revision", revision, "role", "SINK"))));
    }

    private ConnectionRegistry registry() {
        return new ConnectionRegistry(directory, null, null, () -> {});
    }

    private static ObjectNode object(String json) throws Exception {
        return (ObjectNode) Model.JSON.readTree(json);
    }

    private static ObjectNode update(String revision) {
        return Model.JSON.createObjectNode().put("name", "Updated orders").put("endpoint", "jdbc:mysql://db.example:3306")
                .put("username", "team").put("expectedRevision", revision);
    }
}
