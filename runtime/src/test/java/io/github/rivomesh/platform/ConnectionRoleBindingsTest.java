package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.Model;
import io.github.rivomesh.PipelineConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static io.github.rivomesh.platform.ConnectionRegistry.Role.SINK;
import static io.github.rivomesh.platform.ConnectionRegistry.Role.SOURCE;
import static org.junit.jupiter.api.Assertions.*;

class ConnectionRoleBindingsTest {
    @TempDir Path directory;

    @Test void ibmMqProbeReportsWhenTheOptionalDriverIsMissing() {
        var login = new ConnectionRegistry.Definition("ibm-mq", "fixture", "IBM MQ", "IBM_MQ",
                "ibmmq://127.0.0.1:1414/QM1/APP.SVRCONN", "app", "fixture", null, null, null);
        assertEquals("IBM_MQ_SDK_UNAVAILABLE", MessageDestinationConnection.observe(login));
    }

    @Test void catalogueProductsSaveAndReloadTheirDeclaredRolesWithWriteOnlyCredentials() throws Exception {
        var endpoints = Map.ofEntries(
                Map.entry("MYSQL", "jdbc:mysql://db.example"), Map.entry("POSTGRESQL", "jdbc:postgresql://db.example/app"),
                Map.entry("POLARDB", "jdbc:mysql://primary.example:3306/app"), Map.entry("MARIADB", "jdbc:mysql://db.example:3306/app"),
                Map.entry("PERCONA_SERVER", "jdbc:mysql://db.example:3306/app"), Map.entry("TIDB", "jdbc:mysql://db.example:4000/app"),
                Map.entry("ORACLE", "jdbc:oracle:thin:@//db.example:1521/app"), Map.entry("SQLSERVER", "jdbc:sqlserver://db.example;databaseName=app"),
                Map.entry("OPENGAUSS", "jdbc:postgresql://db.example/app"), Map.entry("GAUSSDB", "jdbc:postgresql://db.example/app"),
                Map.entry("KINGBASE", "jdbc:kingbase8://db.example/app"), Map.entry("DM", "jdbc:dm://db.example:5236"),
                Map.entry("IBM_DB2", "jdbc:db2://db.example:50001/APPDB:sslConnection=true;"),
                Map.entry("OCEANBASE", "jdbc:mysql://db.example:2881/app"), Map.entry("GBASE_8A", "jdbc:gbase://db.example/app"),
                Map.entry("GBASE_8C", "jdbc:gbase8c://db.example/app"), Map.entry("GBASE_8S", "jdbc:gbasedbt-sqli://db.example/app"),
                Map.entry("HIVE", "jdbc:hive2://db.example:10000/app"), Map.entry("DORIS", "jdbc:mysql://db.example:9030/app"),
                Map.entry("OSCAR", "jdbc:oscar://db.example:2003/app"), Map.entry("SAP_HANA", "jdbc:sap://db.example:39015"),
                Map.entry("STARROCKS", "jdbc:mysql://db.example:9030/app"),
                Map.entry("GREENPLUM", "jdbc:postgresql://db.example/app"), Map.entry("CLOUDBERRY", "jdbc:postgresql://db.example/app"),
                Map.entry("APACHE_AGE", "jdbc:postgresql://db.example/app"), Map.entry("HBASE", "https://db.example:8080"),
                Map.entry("MONGODB", "mongodb://db.example:27017/app"), Map.entry("REDIS", "rediss://db.example:6380/4"),
                Map.entry("OPENSEARCH", "https://db.example:9200"), Map.entry("QDRANT", "https://db.example:6333"),
                Map.entry("PARQUET", "parquet://local/fixture"),
                Map.entry("CLICKHOUSE", "https://db.example:8443"), Map.entry("KAFKA", "kafka://broker.example:9092"),
                Map.entry("RABBITMQ", "amqps://broker.example:5671"), Map.entry("PULSAR", "pulsar+ssl://broker.example:6651"),
                Map.entry("RABBITMQ_QUEUE", "amqps://broker.example:5671/%2F"),
                Map.entry("RABBITMQ_STREAM", "rabbitmq-stream://broker.example:5552/%2F"),
                Map.entry("NATS_JETSTREAM", "tls://broker.example:4222"), Map.entry("REDIS_STREAMS", "rediss://broker.example:6380/4"),
                Map.entry("ROCKETMQ", "rocketmq://broker.example:9876"), Map.entry("ACTIVEMQ_CLASSIC", "activemq://broker.example:61616"),
                Map.entry("ACTIVEMQ_ARTEMIS", "artemis://broker.example:61616"), Map.entry("EMQX", "mqtts://broker.example:8883"),
                Map.entry("IBM_MQ", "ibmmqs://broker.example:1414/QM1/APP.SVRCONN?cipherSuite=TLS_AES_128_GCM_SHA256&peerName=CN%3Dmq.example"));
        try (var registry = registry()) {
            var products = ConnectionRegistry.products();
            assertEquals(endpoints.keySet(), products.stream().map(row -> row.get("id")).collect(java.util.stream.Collectors.toSet()));
            for (var product : Model.JSON.valueToTree(products)) {
                String id = product.path("id").asText();
                String key = id.toLowerCase(java.util.Locale.ROOT).replace('_', '-');
                var request = Model.JSON.createObjectNode().put("id", key).put("name", id)
                        .put("product", id).put("endpoint", endpoints.get(id));
                if (!"ROCKETMQ".equals(id)) request.put("credential", "fixture-private-shared");
                if (java.util.Set.of("RABBITMQ_STREAM", "EMQX", "IBM_MQ").contains(id)) request.put("username", "fixture");
                var roles = request.putObject("roles");
                for (var capability : product.path("roles")) {
                    String role = capability.path("role").asText();
                    var options = roles.putObject(role);
                    if (!("ROCKETMQ".equals(id) && "SOURCE".equals(role)))
                        options.put("credential", "fixture-private-" + role);
                    if ("SOURCE".equals(role)) switch (id) {
                        case "MYSQL", "POSTGRESQL", "ORACLE", "SQLSERVER" -> options.put("database", "app");
                        case "KAFKA" -> {
                            options.put("username", "fixture");
                            options.putObject("kafka").put("securityProtocol", "SASL_SSL");
                        }
                        case "PULSAR" -> options.putObject("pulsar").put("adminUrl", "https://broker.example:8443")
                                .put("cluster", "fixture").put("listenerName", "custom:pulsar-fixture/vpc-fixture/subnet-fixture");
                        case "RABBITMQ", "RABBITMQ_QUEUE" -> {
                            options.put("username", "fixture");
                            options.putObject("rabbitQueue").put("adminUrl", "https://broker.example:15671");
                        }
                        case "RABBITMQ_STREAM" -> options.put("username", "fixture");
                        case "ROCKETMQ" -> options.putObject("rocketmq").put("broker", "fixture").put("cluster", "fixture");
                        case "ACTIVEMQ_CLASSIC" -> {
                            options.put("username", "fixture");
                            options.putObject("classic").put("brokerName", "fixture")
                                    .put("adminUrl", "http://broker.example:8161/api/jolokia");
                        }
                        case "ACTIVEMQ_ARTEMIS" -> {
                            options.put("username", "fixture");
                            options.putObject("artemis").put("brokerName", "fixture");
                        }
                    }
                }
                if (product.has("providerProblem")) {
                    assertEquals("NATIVE_SNAPSHOT_PROVIDER_NOT_INSTALLED", product.path("providerProblem").asText(), id);
                    assertEquals("UNAVAILABLE", product.path("connectionProbe").asText(), id);
                    assertEquals("UNAVAILABLE", product.path("connectionExplorer").asText(), id);
                    var missing = assertThrows(IllegalArgumentException.class, () -> registry.save(null, request), id);
                    assertEquals("NATIVE_SNAPSHOT_PROVIDER_NOT_INSTALLED", missing.getMessage(), id);
                    continue;
                }
                var saved = registry.save(null, request);
                assertEquals(saved, registry.get(key), id);
                assertEquals("UNTESTED", saved.get("status"), id);
                assertEquals(roles.size(), ((Map<?, ?>) saved.get("roles")).size(), id);
                assertFalse(Model.JSON.writeValueAsString(saved).contains("fixture-private-"), id);
            }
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
            for (var role : java.util.List.of(SOURCE, SINK)) {
                assertThrows(TaskService.Conflict.class, () -> workspace.forRole(role));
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
                     "roles":{"SOURCE":{"username":"snapshot_reader","credential":"fixture-source"}}}
                    """)).get("revision").toString();
            String target = registry.save(null, object("""
                    {"id":"db2-target","name":"Db2 target","product":"IBM_DB2","endpoint":"jdbc:db2://db.example:50000/DESTDB",
                     "roles":{"SINK":{"username":"sink_writer","credential":"fixture-target"}}}
                    """)).get("revision").toString();
            String journal = registry.save(null, object("""
                    {"id":"db2-log","name":"Db2 log","product":"IBM_DB2","endpoint":"jdbc:db2://db.example:50001/LOGDB:sslConnection=true;",
                     "roles":{"SINK":{"username":"journal_writer","credential":"fixture-log"}}}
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

    @Test void roleCredentialsAndDatabaseScopesSurviveRestartWithoutExposingSecrets() throws Exception {
        String revision;
        try (var registry = registry()) {
            var created = registry.save(null, object("""
                    {"id":"orders","name":"Orders","product":"MYSQL","endpoint":"jdbc:mysql://db.example:3306",
                      "username":"team","credential":"team-password","roles":{
                        "SOURCE":{"username":"capture","credential":"capture-password","database":"sales"},
                        "SINK":{"businessSchema":"new sales","managementSchema":"receipts"}}}
                    """));
            JsonNode view = Model.JSON.valueToTree(created);
            revision = view.path("revision").asText();
            assertEquals("capture", view.at("/roles/SOURCE/username").asText());
            assertEquals("sales", view.at("/roles/SOURCE/database").asText());
            assertTrue(view.at("/roles/SOURCE/credentialOverride").asBoolean());
            assertTrue(view.at("/roles/SINK/credentialConfigured").asBoolean());
            assertFalse(view.at("/roles/SINK/credentialOverride").asBoolean());
            assertTrue(view.at("/roles/SINK/username").isMissingNode());
            assertFalse(view.toString().contains("team-password"));
            assertFalse(view.toString().contains("capture-password"));
            assertFalse(Files.readString(directory.resolve("orders.connection")).contains("capture-password"));
        }
        try (var registry = registry()) {
            var definition = registry.binding("orders", revision);
            assertEquals("capture-password", definition.forRole(SOURCE).credential());
            assertEquals("team-password", definition.forRole(SINK).credential());
            assertEquals("new sales", definition.roleSettings(SINK).businessSchema());
            var revised = registry.save("orders", update(revision));
            var stored = registry.binding("orders", revised.get("revision").toString());
            assertEquals("capture-password", stored.forRole(SOURCE).credential());
            assertEquals("receipts", stored.roleSettings(SINK).managementSchema());
        }
    }

    @Test void roleSettingsHaveExplicitResetsAndCannotMoveAnExistingPasswordToANewLogin() throws Exception {
        try (var registry = registry()) {
            var initial = registry.save(null, object("""
                    {"id":"orders","name":"Orders","product":"MYSQL","endpoint":"jdbc:mysql://db.example:3306",
                      "username":"team","credential":"team-password",
                      "roles":{"SOURCE":{"username":"capture","credential":"capture-password","database":"sales"}}}
                    """));
            String revision = initial.get("revision").toString();
            var changedAccount = update(revision);
            changedAccount.putObject("roles").putObject("SOURCE").put("username", "other-capture");
            assertEquals("CONNECTION_REENTER_CREDENTIAL", assertThrows(TaskService.Conflict.class,
                    () -> registry.save("orders", changedAccount)).getMessage());

            var changedEndpoint = update(revision).put("endpoint", "jdbc:mysql://other.example:3306")
                    .put("credential", "fresh-team-password");
            assertEquals("CONNECTION_REENTER_CREDENTIAL", assertThrows(TaskService.Conflict.class,
                    () -> registry.save("orders", changedEndpoint)).getMessage());

            var reset = update(revision);
            reset.putObject("roles").putObject("SOURCE").putNull("username").putNull("credential").putNull("database");
            var saved = registry.save("orders", reset);
            var connection = registry.binding("orders", saved.get("revision").toString());
            assertEquals("team", connection.forRole(SOURCE).username());
            assertEquals("team-password", connection.forRole(SOURCE).credential());
            assertNull(connection.roleSettings(SOURCE).database());
            assertEquals("CONNECTION_ROLE_DISABLED", assertThrows(TaskService.Conflict.class,
                    () -> connection.forRole(SINK)).getMessage());
        }
    }

    @Test void taskBindingRecordsItsRoleAndOnlyFillsMissingTargetScopes() throws Exception {
        try (var registry = registry()) {
            String revision = registry.save(null, object("""
                    {"id":"orders","name":"Orders","product":"MYSQL","endpoint":"jdbc:mysql://db.example:3306",
                      "username":"base","roles":{"SOURCE":{"username":"capture","credential":"source-password",
                      "database":"another_database"},"SINK":{"username":"apply","credential":"sink-password",
                      "businessSchema":"target_scope","managementSchema":"receipt_scope"}}}
                    """)).get("revision").toString();
            JsonNode bindings = Model.JSON.valueToTree(Map.of("source", Map.of("id", "orders", "revision", revision),
                    "targets", Map.of("target", Map.of("id", "orders", "revision", revision, "role", "SINK"))));
            ObjectNode task = object("""
                    {"formatVersion":1,"source":{"type":"MYSQL"},"databases":["sales"],
                     "targets":[{"id":"target","product":"MYSQL"}]}
                    """);
            var resolved = ConnectionTaskBindings.materialize(task, bindings, registry);
            assertEquals("capture", resolved.at("/source/username").asText());
            assertEquals("source-password", resolved.at("/source/password").asText());
            assertTrue(resolved.at("/source/database").isMissingNode());
            assertEquals("apply", resolved.at("/targets/0/username").asText());
            assertEquals("sink-password", resolved.at("/targets/0/password").asText());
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

            var sourceOnly = update(revision);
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
                     "roles":{"SINK":{"username":"journal_writer","credential":"fixture-journal-secret"}}}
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

    @Test void kafkaDestinationInheritsPinnedTlsParameters() throws Exception {
        try (var registry = registry()) {
            String source = registry.save(null, object("""
                    {"id":"orders","name":"Orders","product":"MYSQL","endpoint":"jdbc:mysql://db.example:3306",
                     "roles":{"SOURCE":{"username":"reader"}}}
                    """)).get("revision").toString();
            String sink = registry.save(null, object("""
                    {"id":"secure-kafka","name":"Secure Kafka","product":"KAFKA","endpoint":"kafka://kafka.example:9093",
                     "roles":{"SINK":{"username":"publisher","credential":"publisher-password","kafka":{
                       "securityProtocol":"SASL_SSL","saslMechanism":"SCRAM-SHA-256","tlsTrustCertsFilePath":"/trust/broker.pem",
                       "additionalBootstrapServers":["secondary.example:9093"]}}}}
                    """)).get("revision").toString();
            var task = object("""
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
                     "roles":{"SOURCE":{"username":"capture","credential":"role-secret","database":"private"}}}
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
                {"name":"Known openGauss","product":"OPENGAUSS","roles":{"SINK":{"username":"writer", "credential":"private"}}}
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
