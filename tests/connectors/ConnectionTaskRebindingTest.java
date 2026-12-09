package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.Model;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class ConnectionTaskRebindingTest {
    @TempDir Path directory;

    @Test void rotatesOnePinnedTargetAndKeepsOtherPinsRoutesAndCredentialReferences() throws Exception {
        try (var registry = registry()) {
            var saved = object("""
                    {"id":"primary","name":"Primary","product":"POSTGRESQL",
                     "endpoint":"jdbc:postgresql://target.example:5432/orders","username":"owner","credential":"base-password",
                     "roles":{"SINK":{"username":"loader","credential":"first-password",
                                      "businessSchema":"registry_business","managementSchema":"registry_metadata"}}}
                    """);
            String first = create(registry, saved);
            var current = object("""
                    {"formatVersion":1,"pipelineId":"orders","databases":["sales","inventory"],"nodeId":"pinned-node",
                     "source":{"type":"POSTGRESQL","database":"orders","password":"capture-password",
                               "postgresql":{"url":"jdbc:postgresql://source.example:5432/orders","startLsn":"0/19",
                                             "startSlot":"existing_slot","startTimeline":"1","startSystemId":"123"}},
                     "journal":{"mode":"POSTGRESQL","namespace":"existing_journal","password":"${EXTERNAL_JOURNAL_PASSWORD}"},
                     "targets":[
                       {"id":"a","product":"POSTGRESQL","url":"jdbc:postgresql://target.example:5432/orders",
                        "username":"loader","password":"first-password","mappings":{},"syncMode":"INCREMENTAL_ONLY",
                        "explicitTablesOnly":true,"tableRoutes":[{"sourceDatabase":"sales","sourceTable":"items",
                            "targetSchema":"archive","targetTable":"orders"}]},
                       {"id":"b","product":"MYSQL","url":"jdbc:mysql://other.example/ledger",
                        "password":"second-target-password","metadataSchema":"old_receipts"}],
                     "connectionBindings":{"source":{"id":"capture","revision":"unavailable-old-revision"},
                       "targets":{"a":{"id":"primary","role":"SINK"},"b":{"id":"second","revision":"unavailable-older-revision"}}}}
                    """);
            ((ObjectNode) current.at("/connectionBindings/targets/a")).put("revision", first);
            var documents = new ConfigurationDocuments();
            var visible = documents.redact(current, "orders", "task-revision");
            var before = visible.deepCopy();

            saved.remove(java.util.Set.of("id", "product"));
            saved.put("expectedRevision", first);
            ((ObjectNode) saved.at("/roles/SINK")).put("credential", "rotated-password");
            String latest = registry.save("primary", saved).get("revision").toString();
            var rebound = ConnectionTaskBindings.rebind(visible, targetBinding("a", "primary", latest), registry);
            assertEquals(before, visible);
            assertEquals(before.path("source"), rebound.path("source"));
            assertEquals(before.path("journal"), rebound.path("journal"));
            assertEquals(before.at("/targets/1"), rebound.at("/targets/1"));
            assertEquals(before.at("/connectionBindings/source"), rebound.at("/connectionBindings/source"));
            assertEquals(before.at("/connectionBindings/targets/b"), rebound.at("/connectionBindings/targets/b"));
            assertEquals(java.util.List.of("/connectionBindings/targets/a/revision", "/targets/0/password"),
                    ConfigurationDocuments.changes(visible, rebound));
            assertTrue(rebound.at("/targets/0/metadataSchema").isMissingNode());
            assertEquals(latest, rebound.at("/connectionBindings/targets/a/revision").textValue());
            assertEquals("rotated-password", rebound.at("/targets/0/password").textValue());
            assertFalse(rebound.path("connectionBindings").toString().contains("rotated-password"));
            var restored = documents.restore(rebound, current, "orders", "task-revision");
            assertEquals("capture-password", restored.at("/source/password").textValue());
            assertEquals("${EXTERNAL_JOURNAL_PASSWORD}", restored.at("/journal/password").textValue());
            assertEquals("second-target-password", restored.at("/targets/1/password").textValue());
        }
    }

    @Test void addsTheFirstTargetPinWithoutInjectingImplicitRoutingOrReceiptDefaults() throws Exception {
        try (var registry = registry()) {
            String revision = create(registry, object("""
                    {"id":"orders","name":"Orders","product":"MYSQL","endpoint":"jdbc:mysql://target.example",
                     "roles":{"SINK":{"businessSchema":"other_business","managementSchema":"other_receipts"}}}
                    """));
            var current = object("""
                    {"formatVersion":1,"pipelineId":"copy","databases":["one","two"],
                     "targets":[{"id":"target","product":"MYSQL","url":"jdbc:mysql://target.example"}]}
                    """);
            var result = ConnectionTaskBindings.rebind(current, targetBinding("target", "orders", revision), registry);
            assertEquals(current.path("targets"), result.path("targets"));
            assertEquals(current.path("databases"), result.path("databases"));
            assertEquals("SINK", result.at("/connectionBindings/targets/target/role").textValue());
        }
    }

    @Test void oracleRootAndPdbCanBeReboundIndependently() throws Exception {
        try (var registry = registry()) {
            String root = create(registry, object("""
                    {"id":"root","name":"Root","product":"ORACLE","endpoint":"jdbc:oracle:thin:@//server:1521/database",
                     "roles":{"SOURCE":{"username":"archive_reader","credential":"root-rotated"}}}
                    """));
            String pdb = create(registry, object("""
                    {"id":"pdb","name":"PDB","product":"ORACLE","endpoint":"jdbc:oracle:thin:@//server:1521/pdb",
                     "roles":{"SOURCE":{"username":"pdb_reader","credential":"pdb-rotated"}}}
                    """));
            var current = object("""
                    {"formatVersion":1,"pipelineId":"oracle-copy","source":{
                     "type":"ORACLE","database":"PDB","oracle":{
                      "root":{"url":"jdbc:oracle:thin:@//server:1521/database","username":"archive_reader","password":"previous-root"},
                      "pdb":{"url":"jdbc:oracle:thin:@//server:1521/pdb","username":"pdb_reader","password":{"$rivomeshSecret":"opaque"}},
                      "tables":["APP.ORDERS"],"startScn":"100000","archiveDictionaryStartScn":"90000"}},
                     "connectionBindings":{"source":{"id":"pdb","revision":"old-pdb-revision"},
                                           "oracleRoot":{"id":"root","revision":"old-root-revision"}}}
                    """);
            var result = ConnectionTaskBindings.rebind(current, sourceBinding("oracleRoot", "root", root), registry);
            assertEquals("root-rotated", result.at("/source/oracle/root/password").textValue());
            assertEquals(current.at("/source/oracle/pdb"), result.at("/source/oracle/pdb"));
            assertEquals(current.at("/connectionBindings/source"), result.at("/connectionBindings/source"));

            var both = ConnectionTaskBindings.rebind(result, sourceBinding("source", "pdb", pdb), registry);
            assertEquals("pdb-rotated", both.at("/source/oracle/pdb/password").textValue());
            assertEquals(pdb, both.at("/connectionBindings/source/revision").textValue());
            assertEquals(result.at("/connectionBindings/oracleRoot"), both.at("/connectionBindings/oracleRoot"));
            assertEquals(result.at("/source/oracle/root"), both.at("/source/oracle/root"));
            assertEquals("100000", both.at("/source/oracle/startScn").textValue());
            assertEquals("90000", both.at("/source/oracle/archiveDictionaryStartScn").textValue());
            assertEquals("PDB", both.at("/source/database").textValue());
            assertConflict("CONNECTION_ORACLE_ROOT_REQUIRED",
                    () -> ConnectionTaskBindings.rebind(result, sourceBinding("source", "root", root), registry));
        }
    }

    @Test void mysqlSourceBindingKeepsEffectiveEndpointAndStartPosition() throws Exception {
        try (var registry = registry()) {
            String same = create(registry, object("""
                    {"id":"same","name":"Same","product":"MYSQL","endpoint":"jdbc:mysql://127.0.0.1",
                     "roles":{"SOURCE":{"username":"capture","credential":"rotated"}}}
                    """));
            String moved = create(registry, object("""
                    {"id":"moved","name":"Moved","product":"MYSQL","endpoint":"jdbc:mysql://other.example:3307"}
                    """));
            String changedOptions = create(registry, object("""
                    {"id":"options","name":"Options","product":"MYSQL","endpoint":"jdbc:mysql://127.0.0.1/?useSSL=true"}
                    """));
            var current = object("""
                    {"formatVersion":1,"pipelineId":"mysql-copy","mysqlStartGtidSet":"retained-cut",
                     "source":{"database":"sales","clusterId":"existing-cluster","topology":"AUTO","password":"old"}}
                    """);
            var result = ConnectionTaskBindings.rebind(current, sourceBinding("source", "same", same), registry);
            assertTrue(result.at("/source/host").isMissingNode());
            assertTrue(result.at("/source/port").isMissingNode());
            assertTrue(result.at("/source/jdbcOptions").isMissingNode());
            assertEquals("retained-cut", result.path("mysqlStartGtidSet").textValue());
            assertEquals("existing-cluster", result.at("/source/clusterId").textValue());
            assertEquals("rotated", result.at("/source/password").textValue());
            assertConflict("CONNECTION_MYSQL_SOURCE_IDENTITY_CHANGED",
                    () -> ConnectionTaskBindings.rebind(current, sourceBinding("source", "moved", moved), registry));
            assertConflict("CONNECTION_MYSQL_SOURCE_IDENTITY_CHANGED",
                    () -> ConnectionTaskBindings.rebind(current, sourceBinding("source", "options", changedOptions), registry));

            var source = (ObjectNode) current.get("source");
            source.putArray("nodes").addObject().put("host", "127.0.0.1");
            var explicit = ConnectionTaskBindings.rebind(current, sourceBinding("source", "same", same), registry);
            assertEquals(current.at("/source/nodes"), explicit.at("/source/nodes"));
            source.withArray("nodes").addObject().put("host", "other.example");
            assertConflict("CONNECTION_MYSQL_SINGLE_ADDRESS_REQUIRED",
                    () -> ConnectionTaskBindings.rebind(current, sourceBinding("source", "same", same), registry));
        }
    }

    @Test void validatesProductRoleRevisionAndPhysicalEndpointBeforeConvertingLegacyGauss() throws Exception {
        try (var registry = registry()) {
            String gauss = create(registry, object("""
                    {"id":"open","name":"OpenGauss","product":"OPENGAUSS","endpoint":"jdbc:postgresql://gauss.example:5432/database"}
                    """));
            String mysql = create(registry, object("""
                    {"id":"mysql","name":"MySQL","product":"MYSQL","endpoint":"jdbc:mysql://mysql.example"}
                    """));
            var task = object("""
                    {"formatVersion":1,"pipelineId":"gauss-copy",
                     "targets":[{"id":"legacy","product":"GAUSS","url":"jdbc:postgresql://existing-gauss.example:5432/database"}]}
                    """);
            assertConflict("CONNECTION_GAUSS_ENDPOINT_CHANGED",
                    () -> ConnectionTaskBindings.rebind(task, targetBinding("legacy", "open", gauss), registry));
            assertConflict("CONNECTION_PRODUCT_MISMATCH",
                    () -> ConnectionTaskBindings.rebind(task, targetBinding("legacy", "mysql", mysql), registry));
            assertConflict("CONNECTION_REVISION_CHANGED",
                    () -> ConnectionTaskBindings.rebind(task, targetBinding("legacy", "open", "old"), registry));
            assertEquals("CONNECTION_BINDING_INVALID", assertThrows(IllegalArgumentException.class,
                    () -> ConnectionTaskBindings.rebind(task, targetBinding("absent", "open", gauss), registry)).getMessage());
            var wrongRole = targetBinding("legacy", "open", gauss);
            ((ObjectNode) wrongRole.at("/targets/legacy")).put("role", "SOURCE");
            assertConflict("CONNECTION_BINDING_ROLE_MISMATCH",
                    () -> ConnectionTaskBindings.rebind(task, wrongRole, registry));
            assertEquals("GAUSS", task.at("/targets/0/product").textValue());
            assertTrue(task.path("connectionBindings").isMissingNode());
        }
    }

    private ConnectionRegistry registry() {
        return new ConnectionRegistry(directory, null, null, () -> {});
    }

    private static String create(ConnectionRegistry registry, ObjectNode request) throws Exception {
        return registry.save(null, request).get("revision").toString();
    }

    private static ObjectNode sourceBinding(String field, String connection, String revision) {
        var result = Model.JSON.createObjectNode();
        result.putObject(field).put("id", connection).put("revision", revision);
        return result;
    }

    private static ObjectNode targetBinding(String target, String connection, String revision) {
        var result = Model.JSON.createObjectNode();
        result.putObject("targets").putObject(target).put("id", connection).put("revision", revision);
        return result;
    }

    private static ObjectNode object(String json) throws Exception {
        return (ObjectNode) Model.JSON.readTree(json);
    }

    private static void assertConflict(String reason, org.junit.jupiter.api.function.Executable call) {
        assertEquals(reason, assertThrows(TaskService.Conflict.class, call).getMessage());
    }
}
