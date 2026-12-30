package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.Model;
import io.github.rivomesh.PipelineConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.InetAddress;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.nio.charset.StandardCharsets;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RatisRoutedCommandsTest {
    private static final String VIEWER_TOKEN = "scoped-ratis-catalog-viewer-test-token";
    @TempDir Path directory;

    public static final class FailingDiagnosticWorker {
        public static void main(String[] args) {
            String table = "a".repeat(64);
            System.err.println("PIPELINE_RETRY Busy JOURNAL_STORAGE JOURNAL_BUSY 250");
            System.err.println("PIPELINE_DIAGNOSTIC CLEAR");
            System.err.println("PIPELINE_STAGE SNAPSHOT_STARTED " + table);
            System.err.println("PIPELINE_STAGE SNAPSHOT_COMPLETE " + table + " 2");
            System.err.println("TARGET_SNAPSHOT_DELIVERED pg");
            io.github.rivomesh.FailureDiagnostics.emit("SOURCE_CONNECT", "SOURCE_CONNECTION_TIMEOUT", null,
                    new SQLException("private fixture message", "08001", 57));
            System.err.println("PIPELINE_DIAGNOSTIC SOURCE_CONNECT SOURCE_CONNECTION_TIMEOUT");
            System.exit(12);
        }
    }

    public static final class RecoveredDiagnosticWorker {
        public static void main(String[] args) throws InterruptedException {
            System.err.println("PIPELINE_DIAGNOSTIC CLEAR");
            new CountDownLatch(1).await();
        }
    }

    @Test
    void routesWorkerFailureRetryAndRecoveryFromTheActualExecutor() throws Exception {
        Map<String,Integer> peers;
        try (var a = socket(); var b = socket(); var c = socket()) {
            peers = Map.of("a", a.getLocalPort(), "b", b.getLocalPort(), "c", c.getLocalPort());
        }
        var a = config("a", peers);
        var b = config("b", peers);
        var c = config("c", peers);
        var backend = new PlatformTest.Backend();
        backend.initialize("orders");
        var starts = new AtomicInteger();
        var workers = new TaskWorker.Factory() {
            @Override public TaskWorker start(Path config, Path log, int heap) {
                throw new AssertionError("Expected the supervisor's launch options");
            }

            @Override public TaskWorker start(Path config, Path log, int heap, TaskWorker.LaunchOptions options) throws Exception {
                int attempt = starts.incrementAndGet();
                assertEquals(attempt > 1, options.restarting());
                String main = attempt == 1 ? FailingDiagnosticWorker.class.getName() : RecoveredDiagnosticWorker.class.getName();
                return new TaskWorker.Jvm(config, log, heap, Set.of(), Map.of(), main, options);
            }
        };
        try (var firstTask = tasks(a, new PlatformTest.Backend(), new PlatformTest.Workers());
             var executorTask = new TaskService(b, backend, workers);
             var thirdTask = tasks(c, new PlatformTest.Backend(), new PlatformTest.Workers());
             var ingress = new ConsoleServer(a, firstTask);
             var executor = new ConsoleServer(b, executorTask);
             var third = new ConsoleServer(c, thirdTask)) {
            third.start();
            ingress.start();
            executor.start();
            var orders = PlatformTest.task("orders");
            orders.targets.getFirst().url = "jdbc:postgresql://gaussdb:5432/test";
            executorTask.create(Model.JSON.writeValueAsString(orders), "create_diag_orders");
            executorTask.command("orders", "START", PlatformTest.revision(executorTask, "orders"), "start_diag_orders", -1);
            String remote = endpoint(ingress);
            String route = "/api/tasks/orders/diagnostics";
            var log = Path.of(b.dataDirectory, "logs", "orders.log");
            PlatformTest.await(() -> Model.JSON.valueToTree(WorkerDiagnostics.page(log, "", 20, null))
                    .findValuesAsText("event").stream().filter("CAPTURE_RECOVERED"::equals).count() == 2);
            assertEquals(2, starts.get());
            var task = get(remote, route);
            assertEquals("b", task.path("ownerNodeId").asText());
            var timeline = task.path("events");
            assertEquals(List.of("CAPTURE_RECOVERED", "WORKER_RESTARTING", "WORKER_EXITED", "CAPTURE_FAILURE",
                    "SNAPSHOT_COMPLETE", "SNAPSHOT_STARTED", "CAPTURE_RECOVERED", "RETRY"), timeline.findValuesAsText("event"));
            assertEquals("JOURNAL_BUSY", timeline.at("/7/code").asText());
            assertEquals("250", timeline.at("/7/retryDelayMillis").asText());
            assertEquals("12", timeline.at("/2/exitCode").asText());
            assertEquals("SOURCE_CONNECTION_TIMEOUT", timeline.at("/3/code").asText());
            assertEquals("2", timeline.at("/4/snapshotRows").asText());
            assertEquals(timeline.at("/4/tableReference"), timeline.at("/5/tableReference"));
            assertTrue(Instant.parse(timeline.at("/0/at").asText()).isAfter(Instant.parse(timeline.at("/1/at").asText())));
            var facts = task.at("/failureContexts/0/causes/0");
            assertEquals("08001", facts.path("sqlState").asText());
            assertEquals(57, facts.path("vendorCode").asInt());

            var node = get(remote, "/api/nodes/b/diagnostics?taskId=orders");
            assertEquals("b", node.path("nodeId").asText());
            assertTrue(node.path("events").findValuesAsText("id").containsAll(timeline.findValuesAsText("id")));
            var target = get(remote, route + "?subscriptionId=pg");
            assertEquals("TARGET_SNAPSHOT_DELIVERED", target.at("/events/0/event").asText());
            var bundle = get(remote, "/api/tasks/orders/diagnostic-bundle");
            assertEquals(timeline, bundle.at("/capture/events"));
            assertEquals(task.path("failureContexts"), bundle.path("failureContexts"));
            for (var payload : List.of(task, node, bundle)) {
                assertFalse(payload.toString().contains("private fixture message"));
                assertFalse(payload.toString().contains("source-secret"));
            }
        }
    }

    @Test
    void filtersReplicatedSqlAuditAndExportsTheUnfilteredChain() throws Exception {
        Map<String,Integer> peers;
        try (var a = socket(); var b = socket(); var c = socket()) {
            peers = Map.of("a", a.getLocalPort(), "b", b.getLocalPort(), "c", c.getLocalPort());
        }
        var a = config("a", peers);
        var b = config("b", peers);
        var c = config("c", peers);
        String auditor = "fixture-shared-auditor-token-at-least-32";
        for (var config : List.of(a, b, c))
            config.users.add(PlatformTest.user("audit-reviewer", PlatformConfig.Role.AUDITOR, auditor));
        var password = "audit-fixture-password";
        try (var db = DriverManager.getConnection("jdbc:h2:"+directory.resolve("audit-db"), "sa", password);
             var setup = db.createStatement()) {
            setup.execute("CREATE TABLE ITEM (ID INTEGER PRIMARY KEY, NOTE VARCHAR(80))");
            setup.executeUpdate("INSERT INTO ITEM VALUES (1,'fixture-original-value')");
        }
        var database = org.h2.tools.Server.createTcpServer("-tcpPort", "0", "-baseDir", directory.toString()).start();
        try (var firstTask = tasks(a, new PlatformTest.Backend(), new PlatformTest.Workers());
             var secondTask = tasks(b, new PlatformTest.Backend(), new PlatformTest.Workers());
             var thirdTask = tasks(c, new PlatformTest.Backend(), new PlatformTest.Workers());
             var ingress = new ConsoleServer(a, firstTask);
             var executor = new ConsoleServer(b, secondTask);
             var third = new ConsoleServer(c, thirdTask)) {
            third.start();
            ingress.start();
            executor.start();
            String remote = endpoint(ingress), local = endpoint(executor);
            PlatformTest.await(() -> PlatformTest.http(local, "/api/connections", PlatformTest.TOKEN, null, null).status == 200
                    && PlatformTest.http(remote, "/api/cluster/audit", PlatformTest.TOKEN, null, null).status == 200);
            var connection = Map.of("id", "audit-fixture", "name", "Audit fixture", "product", "H2_DATABASE",
                    "endpoint", "jdbc:h2:tcp://127.0.0.1:"+database.getPort()+"/audit-db",
                    "username", "sa", "credential", password, "roles", Map.of("SOURCE", Map.of(), "SINK", Map.of()));
            var saved = post(local, "/api/connections", Model.JSON.writeValueAsString(connection), "create_audit_fixture", 201);
            String revision = saved.path("revision").asText();
            String query = "/api/v1/connections/audit-fixture/sql";
            var read = Model.JSON.writeValueAsString(Map.of("revision", revision, "role", "SOURCE", "limit", 10,
                    "sql", "SELECT NOTE FROM ITEM WHERE ID=1"));
            var write = Model.JSON.writeValueAsString(Map.of("revision", revision, "role", "SINK", "limit", 10,
                    "sql", "UPDATE ITEM SET NOTE='fixture-updated-value' WHERE ID=1"));
            assertTrue(post(local, query, read, "fixture_query_read", 200).toString().contains("fixture-original-value"));
            post(local, query, write, "fixture_query_write", 200);
            assertTrue(post(local, query, read, "fixture_query_read_again", 200).toString().contains("fixture-updated-value"));

            String audit = "/api/cluster/audit";
            String filters = "?actor=admin&node=b&connection=audit-fixture&action=EXECUTE_NATIVE_SQL&outcome=EXECUTED";
            PlatformTest.await(() -> get(remote, audit+filters).path("events").size() == 3);
            var first = get(remote, audit+filters+"&limit=1");
            var readEvent = first.at("/events/0");
            assertTrue(first.path("filtered").asBoolean());
            assertEquals("b", readEvent.path("originNodeId").asText());
            assertEquals("b", readEvent.at("/sql/executor").asText());
            assertEquals("SOURCE", readEvent.at("/sql/role").asText());
            assertEquals("SELECT ? FROM ? WHERE ? = ?", readEvent.at("/sql/statement").asText());
            assertEquals(1, readEvent.at("/sql/returnedRows").asInt());
            assertEquals(revision, readEvent.at("/sql/connectionRevision").asText());
            String readDetailPath = audit + "/sql-details/" + readEvent.path("sequence").asLong();
            var auditorPage = PlatformTest.http(remote, audit + filters + "&order=desc", auditor, null, null);
            assertEquals(200, auditorPage.status, auditorPage.text);
            assertEquals(3, Model.JSON.readTree(auditorPage.text).path("events").size());
            var auditorProof = PlatformTest.http(endpoint(third), audit + "/export?limit=20", auditor, null, null);
            assertEquals(200, auditorProof.status, auditorProof.text);
            assertTrue(Model.JSON.readTree(auditorProof.text).hasNonNull("throughHash"));
            assertFalse(auditorProof.text.contains("fixture-updated-value"));
            assertEquals(403, PlatformTest.http(remote, readDetailPath, auditor, null, null).status);
            assertEquals(403, PlatformTest.http(remote, "/api/cluster/tasks", auditor, null, null).status);
            var readDetail = get(remote, readDetailPath);
            assertEquals("SELECT NOTE FROM ITEM WHERE ID=1", readDetail.path("statement").asText());
            assertEquals("fixture-original-value", readDetail.at("/results/0/rows/0/0").asText());
            assertEquals(readDetail, get(local, readDetailPath));
            assertEquals(403, PlatformTest.http(remote, readDetailPath, VIEWER_TOKEN, null, null).status);
            assertEquals(404, PlatformTest.http(remote, audit + "/sql-details/99999999", PlatformTest.TOKEN, null, null).status);
            PlatformTest.await(() -> get(remote, audit + "?order=desc&type=OPERATION&action=GET_AUDIT_SQL_DETAIL")
                    .path("events").findValuesAsText("subjectId").contains(readEvent.path("sequence").asText()));
            long through = first.path("through").asLong();
            var second = get(local, audit+filters+"&limit=1&through="+through+"&after="+first.path("next").asLong());
            var writeEvent = second.at("/events/0");
            assertEquals("SINK", writeEvent.at("/sql/role").asText());
            assertEquals("UPDATE ? SET ? = ? WHERE ? = ?", writeEvent.at("/sql/statement").asText());
            assertEquals(1, writeEvent.at("/sql/affectedRows").asInt());
            assertTrue(writeEvent.at("/sql/elapsedMillis").isIntegralNumber());
            var writeDetail = get(endpoint(third), audit + "/sql-details/" + writeEvent.path("sequence").asLong());
            assertEquals("UPDATE ITEM SET NOTE='fixture-updated-value' WHERE ID=1", writeDetail.path("statement").asText());
            assertEquals(1, writeDetail.at("/results/0/affectedRows").asInt());
            var requested = get(remote, audit+filters+"&request=fixture_query_write&through="+through);
            assertEquals(writeEvent, requested.at("/events/0"));
            assertEquals(1, requested.path("events").size());
            var newer = get(remote, audit + filters + "&request=fixture_query_read_again&through=" + through).at("/events/0");
            var newerDetail = get(remote, audit + "/sql-details/" + newer.path("sequence").asLong());
            assertEquals("fixture-updated-value", newerDetail.at("/results/0/rows/0/0").asText());

            var chainFirst = get(remote, audit+"/export?limit=1&through="+through);
            var chainNext = get(local, audit+"/export?limit=100&through="+through+"&after="+chainFirst.path("next").asLong());
            assertEquals(chainFirst.at("/events/0/hash"), chainNext.path("previousHash"));
            assertEquals(chainFirst.path("throughHash"), chainNext.path("throughHash"));
            assertTrue(chainNext.path("events").findValuesAsText("hash").contains(writeEvent.path("hash").asText()));
            assertEquals(400, PlatformTest.http(remote, audit+"/export?connection=audit-fixture", PlatformTest.TOKEN, null, null).status);
            assertEquals(403, PlatformTest.http(remote, audit+filters, VIEWER_TOKEN, null, null).status);
            assertFalse(chainNext.toString().contains(password));
            assertFalse(chainNext.toString().contains("fixture-original-value"));
            assertFalse(chainNext.toString().contains("fixture-updated-value"));

            executor.close();
            var unavailable = PlatformTest.http(remote, readDetailPath, PlatformTest.TOKEN, null, null);
            assertEquals(409, unavailable.status, unavailable.text);
            assertEquals("AUDIT_SQL_ORIGIN_UNAVAILABLE", Model.JSON.readTree(unavailable.text).path("code").asText());
            assertEquals(3, get(remote, audit + filters).path("events").size());
        } finally {
            database.stop();
        }
    }

    @Test
    void testsSavedConnectionRoleOnAnotherRegisteredExecutor() throws Exception {
        Map<String, Integer> peers;
        int unavailablePort;
        try (var a = socket(); var b = socket(); var c = socket(); var unavailable = socket()) {
            peers = Map.of("a", a.getLocalPort(), "b", b.getLocalPort(), "c", c.getLocalPort());
            unavailablePort = unavailable.getLocalPort();
        }
        var a = config("a", peers);
        var b = config("b", peers);
        var c = config("c", peers);
        for (var member : List.of(a, b, c)) {
            member.cluster.heartbeatMillis = 400;
            member.cluster.leaseMillis = 10_000;
            member.cluster.ratis.voterOnlyNodes = List.of("c");
        }
        var backend = new PlatformTest.Backend();
        try (var firstTask = tasks(a, backend, new PlatformTest.Workers());
             var secondTask = tasks(b, backend, new PlatformTest.Workers());
             var voterTask = tasks(c, backend, new PlatformTest.Workers());
             var first = new ConsoleServer(a, firstTask);
             var second = new ConsoleServer(b, secondTask);
             var voter = new ConsoleServer(c, voterTask)) {
            voter.start();
            first.start();
            second.start();
            String ingress = endpoint(first);
            String executor = endpoint(second);
            PlatformTest.await(() -> {
                var result = PlatformTest.http(ingress, "/api/nodes", PlatformTest.TOKEN, null, null);
                if (result.status != 200) return false;
                var page = Model.JSON.readTree(result.text);
                var healthy = new java.util.HashSet<String>();
                for (var node : page.path("nodes"))
                    if ("HEALTHY".equals(node.path("state").asText())) healthy.add(node.path("id").asText());
                return healthy.containsAll(peers.keySet()) && page.path("localNodeEpoch").asLong() > 0
                        && PlatformTest.http(executor, "/readyz", null, null, null).status == 200;
            });
            Path executorLog=Path.of(b.dataDirectory,"logs","routed-orders.log");
            WorkerDiagnostics.append(executorLog,WorkerDiagnostics.Event.SNAPSHOT_COMPLETE,null);
            var routedLogs=get(ingress,"/api/nodes/b/diagnostics?taskId=routed-orders");
            assertEquals("b",routedLogs.path("nodeId").asText());
            assertEquals("NODE_LOCAL",routedLogs.path("coverage").asText());
            assertEquals("SNAPSHOT_COMPLETE",routedLogs.path("events").get(0).path("event").asText());
            var rotated=executorLog.resolveSibling("node-diagnostics.jsonl.1");
            java.nio.file.Files.writeString(rotated,"rotated sample");
            java.nio.file.Files.setLastModifiedTime(rotated,java.nio.file.attribute.FileTime.from(
                    Instant.now().minus(java.time.Duration.ofDays(8))));
            var cleaned=post(ingress,"/api/nodes/b/diagnostics","{\"days\":7}","routed_log_cleanup",200);
            assertEquals(1,cleaned.path("removedSegments").asInt());
            assertFalse(java.nio.file.Files.exists(rotated));
            assertTrue(java.nio.file.Files.exists(executorLog.resolveSibling("node-diagnostics.jsonl")));

            String collection = "/api/connections";
            String id = "pg-route";
            var connection = Map.of("id", id, "name", "Routed PostgreSQL probe", "product", "POSTGRESQL",
                    "endpoint", "jdbc:postgresql://127.0.0.1:" + unavailablePort + "/probe",
                    "username", "default-user", "credential", "fixture-shared-secret",
                    "roles", Map.of("SOURCE", Map.of("database", "probe")));
            var saved = post(ingress, collection, Model.JSON.writeValueAsString(connection), "connection_probe_save", 201);
            String revision = saved.path("revision").asText();
            String target = collection + "/" + id;
            String probe = target + "/test";
            String source = Model.JSON.writeValueAsString(Map.of("expectedRevision", revision, "executorNodeId", "b", "role", "SOURCE"));
            assertEquals(403, PlatformTest.http(ingress, probe, VIEWER_TOKEN, source, "connection_probe_denied").status);
            assertEquals("CONNECTION_EXECUTOR_UNAVAILABLE", post(ingress, probe,
                    Model.JSON.writeValueAsString(Map.of("expectedRevision", revision, "executorNodeId", "absent", "role", "SOURCE")),
                    "connection_probe_absent", 409).path("code").asText());
            assertEquals("CONNECTION_EXECUTOR_UNAVAILABLE", post(ingress, probe,
                    Model.JSON.writeValueAsString(Map.of("expectedRevision", revision, "executorNodeId", "c", "role", "SOURCE")),
                    "connection_probe_voter", 409).path("code").asText());
            assertEquals("CONNECTION_ROLE_DISABLED", post(ingress, probe,
                    Model.JSON.writeValueAsString(Map.of("expectedRevision", revision, "executorNodeId", "b", "role", "SINK")),
                    "connection_probe_disabled_role", 409).path("code").asText());
            var tested = post(ingress, probe, source, "connection_probe_source", 200);
            var observation = tested.path("lastTest");
            assertEquals("b", observation.path("nodeId").asText());
            assertEquals(revision, observation.path("revision").asText());
            assertEquals("SOURCE", observation.path("role").asText());
            assertEquals("FAILED", observation.path("status").asText());
            assertFalse(tested.toString().contains("fixture-shared-secret"));
            assertEquals(tested, get(executor, target));
            PlatformTest.await(() -> !get(executor, target + "/metrics?days=1").path("buckets").isEmpty());
            assertTrue(get(ingress, target + "/metrics?days=1").path("buckets").isEmpty());
            assertEquals("CONNECTION_REVISION_CHANGED", post(ingress, probe,
                    Model.JSON.writeValueAsString(Map.of("expectedRevision", "00000000-0000-0000-0000-000000000000",
                            "executorNodeId", "b", "role", "SOURCE")),
                    "connection_probe_stale", 409).path("code").asText());
            assertEquals(tested, get(executor, target));

            var sink = post(ingress, collection, Model.JSON.writeValueAsString(Map.of("id", "pg-sink",
                    "name", "Draft target", "product", "POSTGRESQL",
                    "endpoint", "jdbc:postgresql://127.0.0.1:" + unavailablePort + "/warehouse",
                    "username", "writer", "credential", "fixture-sink-secret",
                    "roles", Map.of("SINK", Map.of()))), "draft_sink_save", 201);
            ObjectNode draft = Model.JSON.valueToTree(Map.of("formatVersion", 1, "pipelineId", "draft-route",
                    "nodeId", "console-worker", "source", Map.of("type", "POSTGRESQL", "database", "probe",
                            "clusterId", "draft-upstream", "postgresql", Map.of("slotPrefix", "draft_route",
                                    "publication", "draft_route")),
                    "databases", List.of("business"), "targets", List.of(Map.of("id", "warehouse",
                            "product", "POSTGRESQL", "metadataSchema", "rivomesh_meta",
                            "mappings", Map.of("business", "analytics")))));
            var bindings = Map.of("source", Map.of("id", id, "revision", revision, "role", "SOURCE"),
                    "targets", Map.of("warehouse", Map.of("id", "pg-sink",
                            "revision", sink.path("revision").asText(), "role", "SINK")));
            ObjectNode plan = Model.JSON.valueToTree(Map.of("config", draft, "bindings", bindings, "ownerNodeId", "b"));
            String previewPath = "/api/tasks/preview-mapping";
            String planBody = Model.JSON.writeValueAsString(plan);
            assertEquals(403, PlatformTest.http(ingress, previewPath, VIEWER_TOKEN, planBody, "draft_denied").status);
            var preview = post(endpoint(voter), previewPath, planBody, "draft_remote_preview", 200);
            assertEquals("b", preview.path("nodeId").asText());
            var checks = preview.at("/projectionPreview/wizardChecks");
            assertEquals("SOURCE_RESOURCE", checks.at("/0/scope").asText());
            assertEquals("BLOCKED", checks.at("/0/state").asText());
            assertEquals("warehouse", checks.at("/1/id").asText());
            assertEquals("UNCONFIRMED", checks.at("/1/state").asText());
            assertFalse(preview.toString().contains("fixture-"));
            assertEquals(404, PlatformTest.http(executor, "/api/tasks/draft-route", PlatformTest.TOKEN, null, null).status);
            plan.put("ownerNodeId", "c");
            assertEquals("CONNECTION_EXECUTOR_UNAVAILABLE", post(ingress, previewPath,
                    Model.JSON.writeValueAsString(plan), "draft_voter_target", 409).path("code").asText());
            plan.remove("ownerNodeId");
            plan.put("placement", "AUTO");
            var sample = post(ingress, previewPath, Model.JSON.writeValueAsString(plan), "draft_auto_sample", 200);
            assertEquals("a", sample.path("nodeId").asText());
            assertEquals("AUTO_SAMPLE", sample.path("placementScope").asText());
        }
    }

    @Test
    void acceptsOfflineStopAtAnotherEndpointAndNeverRelaunchesTheOwnerWorker() throws Exception {
        Map<String, Integer> peers;
        try (var a = socket(); var b = socket(); var c = socket()) {
            peers = Map.of("a", a.getLocalPort(), "b", b.getLocalPort(), "c", c.getLocalPort());
        }
        var a = config("a", peers);
        var b = config("b", peers);
        var c = config("c", peers);
        var backend = new PlatformTest.Backend();
        backend.initialize("orders");
        backend.initialize("invoices");
        var workers = new PlatformTest.Workers();
        try (var secondTask = tasks(b, backend, new PlatformTest.Workers());
             var thirdTask = tasks(c, backend, new PlatformTest.Workers());
             var second = new ConsoleServer(b, secondTask);
             var third = new ConsoleServer(c, thirdTask)) {
            secondTask.create(Model.JSON.writeValueAsString(PlatformTest.task("orders")), "staged_orders_copy");
            var invoices = PlatformTest.task("invoices");
            invoices.source.serverId++;
            thirdTask.create(Model.JSON.writeValueAsString(invoices), "ratis_create_invoices");
            thirdTask.command("invoices", "START", PlatformTest.revision(thirdTask, "invoices"), "ratis_start_invoices", -1);
            second.start();
            third.start();
            String incoming = endpoint(second);
            String alternate = endpoint(third);
            String revision;
            try (var ownerTask = tasks(a, backend, workers); var owner = new ConsoleServer(a, ownerTask)) {
                var orders=PlatformTest.task("orders");
                orders.targets.getFirst().url="jdbc:postgresql://gaussdb:5432/test";
                ownerTask.create(Model.JSON.writeValueAsString(orders), "ratis_create_orders");
                ownerTask.command("orders", "START", PlatformTest.revision(ownerTask, "orders"), "ratis_start_orders", -1);
                owner.start();
                PlatformTest.await(() -> workers.active.get() == 1);
                revision = PlatformTest.revision(ownerTask, "orders");
                String activeEndpoint = "/api/tasks/orders/configuration";
                PlatformTest.await(() -> hasPublishedRevision(alternate, activeEndpoint, revision));
                PlatformTest.await(() -> hasPublishedRevision(incoming, "/api/tasks/invoices/configuration",
                        PlatformTest.revision(thirdTask, "invoices")));
                var conflictingSource = PlatformTest.task("source_collision");
                conflictingSource.source.serverId = invoices.source.serverId;
                assertAdmissionRefused(ownerTask, conflictingSource, "REPLICATION_SERVER_ID_COLLISION");
                var conflictingTarget = PlatformTest.task("target_collision");
                conflictingTarget.source.serverId = invoices.source.serverId + 1;
                conflictingTarget.targets.getFirst().mappings.put("target_collision", "orders");
                assertAdmissionRefused(thirdTask, conflictingTarget, "DESTINATION_OVERLAP");
            }
            assertEquals(0, workers.active.get());
            String configPath = "/api/tasks/orders/configuration";
            var offlineView = get(incoming, configPath);
            assertEquals("a", offlineView.path("ownerNodeId").asText());
            assertEquals(revision, offlineView.path("revision").asText());
            assertTrue(offlineView.path("config").path("source").path("password").isObject());
            assertTrue(!offlineView.toString().contains("source-secret"));
            String exportPath=configPath+"/export";
            var exported=get(incoming,exportPath);
            assertEquals(exported,get(alternate,exportPath));
            String yaml=exported.path("yaml").textValue();
            assertTrue(yaml.contains("formatVersion: 1"));
            assertTrue(yaml.contains("RIVOMESH_TASK_"));
            assertFalse(yaml.contains("$rivomeshSecret"));
            assertFalse(yaml.contains("source-secret"));
            assertFalse(yaml.contains("target-secret"));
            assertFalse(yaml.contains("path:"));
            assertEquals(403,PlatformTest.http(incoming,exportPath,VIEWER_TOKEN,null,null).status);
            var inlineExport=PlatformTest.http(incoming,"/api/tasks/invoices/configuration/export",
                    PlatformTest.TOKEN,null,null);
            assertEquals(409,inlineExport.status);
            assertEquals("CONFIG_EXPORT_INLINE_CREDENTIALS",Model.JSON.readTree(inlineExport.text).path("code").asText());
            assertFalse(inlineExport.text.contains("url-secret"));
            verifyCatalog(incoming, alternate);
            var offlineHistory = PlatformTest.http(incoming, configPath + "/history", PlatformTest.TOKEN, null, null);
            assertEquals(409, offlineHistory.status);
            assertEquals("OWNER_QUERY_UNAVAILABLE", Model.JSON.readTree(offlineHistory.text).path("code").asText());
            String route = "/api/tasks/orders/actions";
            String body = Model.JSON.writeValueAsString(Map.of("action", "STOP", "expectedRevision", revision));
            String request = "ratis_remote_stop";
            JsonNode queued = post(incoming, route, body, request, 202);
            assertEquals("QUEUED", queued.path("phase").asText());
            assertEquals("a", queued.path("ownerNodeId").asText());
            assertEquals(queued, post(alternate, route, body, request, 202));
            assertEquals(queued, get(alternate, "/api/tasks/orders/control-commands/latest"));
            String different = Model.JSON.writeValueAsString(Map.of("action", "START", "expectedRevision", revision));
            assertEquals("REQUEST_ID_REUSED", post(alternate, route, different, request, 409).path("code").asText());

            var missingKey = config("a", peers);
            missingKey.cluster.ratis.commandKey = null;
            verifyKeyFailure(missingKey, backend, workers, body, "RATIS_COMMAND_KEY_REQUIRED");
            var wrongKey = config("a", peers);
            wrongKey.cluster.ratis.commandKey = Base64.getEncoder().encodeToString(new byte[32]);
            verifyKeyFailure(wrongKey, backend, workers, body, "RATIS_COMMAND_POLICY_MISMATCH");
            assertEquals("QUEUED", get(incoming, "/api/tasks/orders/control-commands/" + request).path("phase").asText());

            String originalBody;
            String segmentedSecret = "preview-secret-" + "字".repeat(23_000);
            try (var ownerTask = tasks(a, backend, workers); var owner = new ConsoleServer(a, ownerTask)) {
                owner.start();
                String receiptRoute = "/api/tasks/orders/control-commands/" + request;
                PlatformTest.await(() -> "SUCCEEDED".equals(get(incoming, receiptRoute).path("phase").asText()));
                assertEquals(get(incoming, receiptRoute), get(alternate, receiptRoute));
                assertEquals(get(incoming, receiptRoute), get(alternate, "/api/tasks/orders/control-commands/latest"));
                assertEquals("STOPPED", ownerTask.view("orders").get("desired"));
                assertEquals(1, workers.starts.get());
                assertEquals(0, workers.active.get());

                String staleStart = "/api/tasks/orders/control-commands/ratis_stale_start";
                post(incoming, route, different, "ratis_stale_start", 202);
                PlatformTest.await(() -> "REJECTED".equals(get(alternate, staleStart).path("phase").asText()));
                assertEquals("REVISION_CHANGED", get(alternate, staleStart).path("code").asText());
                assertEquals(get(alternate, staleStart), get(incoming, "/api/tasks/orders/control-commands/latest"));
                assertEquals("SUCCEEDED", get(incoming, receiptRoute).path("phase").asText());
                assertEquals(1, workers.starts.get());

                String archiveRequest = "ratis_archive_orders";
                String archiveRevision = PlatformTest.revision(ownerTask, "orders");
                String archiveBody = Model.JSON.writeValueAsString(Map.of(
                        "action", TaskRequest.ARCHIVE_TASK, "expectedRevision", archiveRevision));
                post(incoming, route, archiveBody, archiveRequest, 202);
                String archiveReceipt = "/api/tasks/orders/control-commands/" + archiveRequest;
                PlatformTest.await(() -> "SUCCEEDED".equals(get(alternate, archiveReceipt).path("phase").asText()));
                assertEquals("ARCHIVED", get(incoming, "/api/tasks/orders").path("desired").asText());
                assertEquals("TASK_ARCHIVED", get(alternate, archiveReceipt).path("code").asText());
                assertEquals("SUCCEEDED", post(alternate, route, archiveBody, archiveRequest, 202).path("phase").asText());

                String restoreRequest = "ratis_restore_orders";
                String restoreBody = Model.JSON.writeValueAsString(Map.of("action", TaskRequest.RESTORE_ARCHIVED_TASK,
                        "expectedRevision", PlatformTest.revision(ownerTask, "orders")));
                post(alternate, route, restoreBody, restoreRequest, 202);
                String restoreReceipt = "/api/tasks/orders/control-commands/" + restoreRequest;
                PlatformTest.await(() -> "SUCCEEDED".equals(get(incoming, restoreReceipt).path("phase").asText()));
                assertEquals("STOPPED", ownerTask.view("orders").get("desired"));
                assertEquals(1, workers.starts.get());

                var configuration = ownerTask.configuration("orders");
                var document = (ObjectNode) configuration.get("config");
                ((ObjectNode) document.get("source")).put("password", segmentedSecret);
                document.put("chunkSize", 2);
                originalBody = Model.JSON.writeValueAsString(
                        Map.of("config", document, "expectedRevision", configuration.get("revision")));
                var preview = post(alternate, configPath + "/validate", originalBody, "ratis_review_change", 200);
                assertTrue(!preview.path("migrationRequired").asBoolean());
                assertTrue(preview.path("changedPaths").toString().contains("/chunkSize"));
                assertTrue(!preview.toString().contains(segmentedSecret));
            }

            String editId = "ratis_remote_edit";
            assertEquals("QUEUED", put(incoming, configPath, originalBody, editId).path("phase").asText());
            assertEquals("QUEUED", get(alternate, "/api/tasks/orders/control-commands/" + editId).path("phase").asText());
            try (var ownerTask = tasks(a, backend, workers); var owner = new ConsoleServer(a, ownerTask)) {
                owner.start();
                PlatformTest.await(() -> "SUCCEEDED".equals(
                        get(alternate, "/api/tasks/orders/control-commands/" + editId).path("phase").asText()));
                var edited = PipelineConfig.parse(ownerTask.ownerDocuments().get("orders"), Path.of(a.tasksDirectory));
                assertEquals(segmentedSecret, edited.source.password);
                assertEquals("target-secret", edited.targets.getFirst().password);
                String editedRevision = PlatformTest.revision(ownerTask, "orders");
                PlatformTest.await(() -> hasPublishedRevision(incoming, configPath, editedRevision));
                assertEquals(2, get(incoming, configPath).path("config").path("chunkSize").asInt());

                String key = Base64.getEncoder().encodeToString(new byte[32]);
                String archiveRoute = configPath + "/backup";
                String export = Model.JSON.writeValueAsString(Map.of("backupKey", key, "expectedRevision", editedRevision));
                var archive = post(incoming, archiveRoute, export, "ratis_export_backup", 200);
                assertEquals("orders", archive.path("taskId").asText());
                assertTrue(archive.path("encryptedYaml").asText().startsWith("v1."));
                assertTrue(!archive.toString().contains("target-secret"));
                assertEquals(403, PlatformTest.http(alternate, archiveRoute, VIEWER_TOKEN, export, "ratis_declined_export").status);
                byte[] wrongBackupKey = new byte[32];
                wrongBackupKey[0] = 1;
                String wrongRestore = Model.JSON.writeValueAsString(Map.of("archive", archive, "expectedRevision", editedRevision,
                        "backupKey", Base64.getEncoder().encodeToString(wrongBackupKey)));
                assertEquals("CONFIG_BACKUP_AUTHENTICATION_FAILED",
                        post(alternate, archiveRoute + "/validate", wrongRestore, "ratis_invalid_backup", 409).path("code").asText());

                JsonNode history = get(incoming, configPath + "/history");
                assertEquals("EDIT_CONFIG", history.path("versions").path(0).path("action").asText());
                String reference = history.path("versions").path(1).path("reference").asText();
                String restoreBody = Model.JSON.writeValueAsString(Map.of(
                        "reference", reference, "expectedRevision", PlatformTest.revision(ownerTask, "orders")));
                var restorePreview = post(alternate, configPath + "/restore/validate", restoreBody, "ratis_review_restore", 200);
                assertTrue(!restorePreview.path("migrationRequired").asBoolean());
                assertTrue(restorePreview.path("changedPaths").toString().contains("/chunkSize"));
                String restoreId = "ratis_remote_restore";
                post(alternate, configPath + "/restore", restoreBody, restoreId, 202);
                PlatformTest.await(() -> "SUCCEEDED".equals(
                        get(incoming, "/api/tasks/orders/control-commands/" + restoreId).path("phase").asText()));
                var restored = PipelineConfig.parse(ownerTask.ownerDocuments().get("orders"), Path.of(a.tasksDirectory));
                assertEquals("source-secret", restored.source.password);
                String encryptedRestore = Model.JSON.writeValueAsString(Map.of("archive", archive,
                        "expectedRevision", PlatformTest.revision(ownerTask, "orders"), "backupKey", key));
                var backupPreview = post(incoming, archiveRoute + "/validate", encryptedRestore, "ratis_preview_backup", 200);
                assertTrue(!backupPreview.path("migrationRequired").asBoolean());
                assertTrue(backupPreview.path("changedPaths").toString().contains("/chunkSize"));
                assertTrue(!backupPreview.toString().contains("target-secret"));
                String importId = "ratis_restore_backup";
                var imported = put(alternate, archiveRoute, encryptedRestore, importId);
                assertEquals("QUEUED", imported.path("phase").asText());
                PlatformTest.await(() -> "SUCCEEDED".equals(
                        get(incoming, "/api/tasks/orders/control-commands/" + importId).path("phase").asText()));
                var recovered = PipelineConfig.parse(ownerTask.ownerDocuments().get("orders"), Path.of(a.tasksDirectory));
                assertEquals(segmentedSecret, recovered.source.password);
                assertEquals(2, recovered.chunkSize);
                assertEquals(1, workers.starts.get());
                post(incoming, route, Model.JSON.writeValueAsString(Map.of("action", "FAILURE_REVIEW",
                        "expectedRevision", revision, "subscriptionId", "pg", "errorCount", 1)),
                        "ratis_recovery_receipt", 202);
                String recovery = "/api/tasks/orders/recovery-receipts/ratis_recovery_receipt";
                PlatformTest.await(() -> "REJECTED".equals(get(alternate, recovery).path("status").asText()));
            }
            verifyRecoveryReceipt(incoming, alternate);
            verifyPlacement(incoming, alternate, secondTask, thirdTask);
            verifyAudit(incoming, alternate, request);
            verifySharedBrowserSession(incoming, alternate);
            try (var ownerTask = tasks(a, backend, workers); var owner = new ConsoleServer(a, ownerTask)) {
                owner.start();
                PlatformTest.await(() -> hasPublishedRevision(incoming, configPath, PlatformTest.revision(ownerTask, "orders")));
                String archiveBody = Model.JSON.writeValueAsString(Map.of("action", TaskRequest.ARCHIVE_TASK,
                        "expectedRevision", PlatformTest.revision(ownerTask, "orders")));
                String actionPath = "/api/tasks/orders/actions";
                String receipts = "/api/tasks/orders/control-commands/";
                post(incoming, actionPath, archiveBody, "ratis_archive_for_delete", 202);
                PlatformTest.await(() -> "SUCCEEDED".equals(get(alternate, receipts + "ratis_archive_for_delete").path("phase").asText()));
                String archiveRevision = PlatformTest.revision(ownerTask, "orders");
                var deletion = Model.JSON.createObjectNode().put("action", TaskRequest.DELETE_ARCHIVED_TASK)
                        .put("expectedRevision", archiveRevision);
                assertEquals("TASK_DELETE_CONFIRMATION_REQUIRED",
                        post(incoming, actionPath, deletion.toString(), "ratis_delete_without_confirmation", 400).path("code").asText());
                deletion.put("confirmedTaskId", "orders");
                assertEquals(403, PlatformTest.http(alternate, actionPath, VIEWER_TOKEN,
                        deletion.toString(), "ratis_viewer_cannot_delete").status);
                String requestId = "ratis_delete_archived_orders";
                post(alternate, actionPath, deletion.toString(), requestId, 202);
                String deleteReceipt = receipts + requestId;
                PlatformTest.await(() -> !Set.of("QUEUED", "ACCEPTED").contains(get(incoming, deleteReceipt).path("phase").asText()));
                JsonNode deleted = get(incoming, deleteReceipt);
                assertEquals("SUCCEEDED", deleted.path("phase").asText(), deleted.toString());
                assertEquals("TASK_DELETED", post(incoming, actionPath, deletion.toString(), requestId, 202).path("code").asText());
                assertEquals(1, workers.starts.get());
            }
            assertEquals(404, PlatformTest.http(incoming, "/api/tasks/orders", PlatformTest.TOKEN, null, null).status);
            assertEquals(404, PlatformTest.http(alternate, configPath, PlatformTest.TOKEN, null, null).status);
            verifySecurityAudit(incoming, alternate);
        }
    }

    @Test
    void readsCurrentOwnerTaskAndSubscriptionHistoryThroughAnotherEntry() throws Exception {
        Map<String, Integer> peers;
        try (var a = socket(); var b = socket(); var c = socket()) {
            peers = Map.of("a", a.getLocalPort(), "b", b.getLocalPort(), "c", c.getLocalPort());
        }
        var a = config("a", peers);
        var b = config("b", peers);
        var backend = new PlatformTest.Backend();
        var workers = new PlatformTest.Workers();
        backend.states.put("orders", metricStatus("journal-1", 7, 4));
        try (var ownerTasks = tasks(a, backend, workers);
             var entryTasks = tasks(b, new PlatformTest.Backend(), new PlatformTest.Workers());
             var owner = new ConsoleServer(a, ownerTasks);
             var entry = new ConsoleServer(b, entryTasks)) {
            var orders = PlatformTest.task("orders");
            orders.targets.getFirst().url = "jdbc:postgresql://gaussdb:5432/test";
            ownerTasks.create(Model.JSON.writeValueAsString(orders), "create_history_orders");
            ownerTasks.command("orders", "START", PlatformTest.revision(ownerTasks, "orders"), "start_history_orders", -1);
            owner.start();
            entry.start();
            PlatformTest.await(() -> workers.active.get() == 1);
            String incoming = endpoint(entry);
            String revision = PlatformTest.revision(ownerTasks, "orders");
            PlatformTest.await(() -> hasPublishedRevision(incoming, "/api/tasks/orders/configuration", revision));
            String route = "/api/tasks/orders/metrics?metric=pending_transactions&days=30";
            PlatformTest.await(() -> {
                var result = PlatformTest.http(incoming, route, VIEWER_TOKEN, null, null);
                return result.status == 200 && Model.JSON.readTree(result.text).path("buckets").size() == 1;
            });
            var history = PlatformTest.http(incoming, route, VIEWER_TOKEN, null, null);
            assertEquals(200, history.status, history.text);
            JsonNode flow = Model.JSON.readTree(history.text);
            assertEquals("OWNER_LOCAL", flow.path("coverage").asText());
            assertEquals("OWNER_ASSIGNMENT", flow.path("seriesProvenance").asText());
            assertEquals("a", flow.path("nodeId").asText());
            assertEquals(revision, flow.path("taskRevision").asText());
            assertTrue(flow.path("partial").asBoolean());
            assertEquals(7, flow.path("buckets").get(0).path("latest").asInt());
            var subscription = get(incoming, route + "&subscription=pg");
            assertEquals(4, subscription.path("buckets").get(0).path("latest").asInt());
            var denied = PlatformTest.http(incoming, route.replace("/orders/", "/invoices/"), VIEWER_TOKEN, null, null);
            assertEquals(404, denied.status, denied.text);
            assertEquals("TASK_NOT_FOUND", Model.JSON.readTree(denied.text).path("code").asText());

            backend.states.put("orders", metricStatus("journal-2", 9, 5));
            var current = HistoricalMetrics.Subject.dataFlow("orders", "journal-2");
            PlatformTest.await(() -> {
                if (!current.equals(ownerTasks.workspaceMetricsSubject("orders", null))) return false;
                var refreshed = PlatformTest.http(incoming, route, PlatformTest.TOKEN, null, null);
                return refreshed.status == 200
                        && Model.JSON.readTree(refreshed.text).path("buckets").path(0).path("latest").asInt() == 9;
            });
            var changed = get(incoming, route);
            assertEquals(9, changed.path("buckets").get(0).path("latest").asInt());
            assertEquals(9, changed.path("buckets").get(0).path("minimum").asInt());

            backend.states.put("orders", Map.of("run_state", "RUNNING"));
            PlatformTest.await(() -> ownerTasks.workspaceMetricsSubject("orders", null) == null);
            var missing = PlatformTest.http(incoming, route, VIEWER_TOKEN, null, null);
            assertEquals(404, missing.status, missing.text);
            assertEquals("WORKSPACE_METRICS_NO_LOCAL_SERIES", Model.JSON.readTree(missing.text).path("code").asText());
        }
    }

    @Test
    void readsOnlyTheSelectedPriorDirectoryAndCurrentJournalGeneration() throws Exception {
        Map<String, Integer> peers;
        try (var a = socket(); var b = socket(); var c = socket()) {
            peers = Map.of("a", a.getLocalPort(), "b", b.getLocalPort(), "c", c.getLocalPort());
        }
        var a = config("a", peers);
        var b = config("b", peers);
        var c = config("c", peers);
        String restricted = "current-metrics-node-scoped-viewer-test-token";
        for (var config : List.of(a, b, c)) {
            var viewer = PlatformTest.user("current-only", PlatformConfig.Role.VIEWER, restricted);
            viewer.taskIds = List.of("orders");
            config.users.add(viewer);
        }
        var backend = new PlatformTest.Backend();
        var workers = new PlatformTest.Workers();
        backend.states.put("orders", metricStatus("journal-1", 7, 4));
        try (var oldTasks = tasks(a, new PlatformTest.Backend(), new PlatformTest.Workers());
             var ownerTasks = tasks(b, backend, workers);
             var entryTasks = tasks(c, new PlatformTest.Backend(), new PlatformTest.Workers());
             var old = new ConsoleServer(a, oldTasks);
             var owner = new ConsoleServer(b, ownerTasks);
             var entry = new ConsoleServer(c, entryTasks)) {
            // The same authorization fixture is installed on all entries before serving requests.
            var accountField = TaskService.class.getDeclaredField("configuredAccounts");
            accountField.setAccessible(true);
            for (var tasks : List.of(oldTasks, ownerTasks, entryTasks)) {
                ((AccountDirectory.State) accountField.get(tasks)).users.get("current-only").nodeIds = List.of("b", "c");
            }
            var orders = PlatformTest.task("orders");
            orders.targets.getFirst().url = "jdbc:postgresql://gaussdb:5432/test";
            ownerTasks.create(Model.JSON.writeValueAsString(orders), "create_previous_metrics_orders");
            ownerTasks.command("orders", "START", PlatformTest.revision(ownerTasks, "orders"), "start_previous_metrics_orders", -1);
            old.start();
            owner.start();
            entry.start();
            PlatformTest.await(() -> workers.active.get() == 1);
            String ingress = endpoint(entry);
            PlatformTest.await(() -> hasPublishedRevision(ingress, "/api/tasks/orders/configuration",
                    PlatformTest.revision(ownerTasks, "orders")));
            String route = "/api/tasks/orders/metrics?metric=pending_transactions&days=1";
            // A prior assignment and its persisted telemetry are fixtures. Requests use the real Raft mailbox and HTTP entries.
            var prior = WorkspaceOwnership.initial("a", oldTasks.ownerDirectoryIdentity()).assignments().getFirst();
            oldTasks.workspaceMetrics().observeAssignedTask(WorkspaceMetrics.assignedTaskSnapshot("orders", prior.id(),
                    Instant.now().minusSeconds(90), metricStatus("journal-1", 17, 14)));
            var workerPrior = WorkspaceMetrics.assignedSubject(WorkspaceMetrics.workerSubject("orders"), prior.id());
            oldTasks.workspaceMetrics().observeLifecycle(new HistoricalMetrics.Lifecycle("a", HistoricalMetrics.ProcessRole.WORKER,
                    "orders", workerPrior.generation(), UUID.randomUUID(), HistoricalMetrics.ProcessEvent.START_ATTEMPT,
                    Instant.now().minusSeconds(90), null));
            var stored = controlDirectory(owner);
            String key = "tasks/owners/" + AuditStore.hash("orders");
            var head = stored.controlStore().value(key);
            var elected = Model.JSON.readValue(head.value(), RatisNodeDirectory.TaskOwner.class);
            var lineage = new WorkspaceOwnership(true, List.of(prior, elected.workspaceOwnership().assignments().getLast()));
            assertEquals(RatisControlStore.Status.APPLIED, stored.controlStore().mutate(new RatisControlStore.Mutation(
                    UUID.randomUUID(), key, head.revision(), Model.JSON.writeValueAsString(elected.withWorkspaceOwnership(lineage)))).status());

            PlatformTest.await(() -> {
                var result = PlatformTest.http(ingress, route, VIEWER_TOKEN, null, null);
                return result.status == 200 && Model.JSON.readTree(result.text).path("buckets").size() == 1;
            });
            var current = get(ingress, route);
            assertTrue(current.path("earlierAssignmentsOmitted").asBoolean());
            assertEquals(prior.id().toString(), current.path("priorAssignments").path(0).path("id").asText());
            assertEquals(7, current.path("buckets").path(0).path("latest").asInt());
            var restrictedList = PlatformTest.http(ingress, route, restricted, null, null);
            assertEquals(200, restrictedList.status, restrictedList.text);
            assertTrue(Model.JSON.readTree(restrictedList.text).path("priorAssignments").isEmpty());
            assertFalse(Model.JSON.readTree(restrictedList.text).path("earlierAssignmentsOmitted").asBoolean());
            String previousRoute = route + "&assignment=" + prior.id();
            assertEquals(404, PlatformTest.http(ingress, previousRoute, restricted, null, null).status);
            var previous = get(ingress, previousRoute);
            assertEquals("PRIOR_ASSIGNMENT", previous.path("coverage").asText());
            assertEquals("a", previous.path("nodeId").asText());
            assertEquals(17, previous.path("buckets").path(0).path("latest").asInt());
            assertFalse(previous.has("priorPartition"));
            assertEquals(14, get(ingress, previousRoute + "&subscription=pg").path("buckets").path(0).path("latest").asInt());
            String workerRoute = route.replace("pending_transactions", "worker_lifecycle");
            var currentWorkers = get(ingress, workerRoute);
            assertEquals(1, currentWorkers.path("totals").path("START_ATTEMPT").asInt());
            assertEquals(0, currentWorkers.path("totals").path("RESTARTED").asInt());
            var priorWorkers = get(ingress, workerRoute + "&assignment=" + prior.id());
            assertEquals(1, priorWorkers.path("totals").path("START_ATTEMPT").asInt());
            assertEquals("a", priorWorkers.path("nodeId").asText());
            assertEquals(404, PlatformTest.http(ingress, workerRoute + "&assignment=" + prior.id(), restricted, null, null).status);
            assertEquals(400, PlatformTest.http(ingress, previousRoute.replace("pending_transactions", "delivery_latency_ms")
                    + "&subscription=pg", VIEWER_TOKEN, null, null).status);

            backend.states.put("orders", metricStatus("journal-2", 9, 5));
            PlatformTest.await(() -> HistoricalMetrics.Subject.dataFlow("orders", "journal-2")
                    .equals(ownerTasks.workspaceMetricsSubject("orders", null)));
            assertTrue(get(ingress, previousRoute).path("buckets").isEmpty());
            old.close();
            var unavailable = PlatformTest.http(ingress, previousRoute, VIEWER_TOKEN, null, null);
            assertEquals(503, unavailable.status, unavailable.text);
            assertEquals("WORKSPACE_METRICS_NODE_UNAVAILABLE", Model.JSON.readTree(unavailable.text).path("code").asText());

            String nodeKey = "registry/nodes/a";
            var stopped = stored.controlStore().value(nodeKey);
            var oldRegistration = Model.JSON.readValue(stopped.value(), RatisNodeDirectory.Registration.class);
            oldRegistration.node().ownerDirectoryId = UUID.randomUUID().toString();
            long now = System.currentTimeMillis();
            var replacement = new RatisNodeDirectory.Registration(oldRegistration.node(), List.of(), oldRegistration.epoch() + 1,
                    now, now + a.cluster.leaseMillis, false);
            assertEquals(RatisControlStore.Status.APPLIED, stored.controlStore().mutate(new RatisControlStore.Mutation(
                    UUID.randomUUID(), nodeKey, stopped.revision(), Model.JSON.writeValueAsString(replacement))).status());
            var wrongDirectory = PlatformTest.http(ingress, previousRoute, VIEWER_TOKEN, null, null);
            assertEquals(503, wrongDirectory.status, wrongDirectory.text);
            assertEquals("WORKSPACE_METRICS_NODE_UNAVAILABLE", Model.JSON.readTree(wrongDirectory.text).path("code").asText());
        }
    }

    private static RatisNodeDirectory controlDirectory(ConsoleServer server) throws ReflectiveOperationException {
        var nodesField = ConsoleServer.class.getDeclaredField("nodes");
        nodesField.setAccessible(true);
        var storeField = NodeDirectory.class.getDeclaredField("store");
        storeField.setAccessible(true);
        return (RatisNodeDirectory) storeField.get(nodesField.get(server));
    }

    @Test
    void readsSelectedNodeHistoryThroughAnotherRatisEntry() throws Exception {
        Map<String, Integer> peers;
        try (var a = socket(); var b = socket(); var c = socket()) {
            peers = Map.of("a", a.getLocalPort(), "b", b.getLocalPort(), "c", c.getLocalPort());
        }
        var a = config("a", peers);
        var b = config("b", peers);
        var c = config("c", peers);
        for (var member : List.of(a, b, c)) {
            member.cluster.heartbeatMillis = 400;
            member.cluster.leaseMillis = 10_000;
            member.cluster.ratis.voterOnlyNodes = List.of("c");
        }
        var backend = new PlatformTest.Backend();
        try (var selectedTasks = tasks(a, backend, new PlatformTest.Workers());
             var ingressTasks = tasks(b, backend, new PlatformTest.Workers());
             var voterTasks = tasks(c, backend, new PlatformTest.Workers());
             var selected = new ConsoleServer(a, selectedTasks);
             var ingress = new ConsoleServer(b, ingressTasks);
             var voter = new ConsoleServer(c, voterTasks)) {
            voter.start();
            selected.start();
            ingress.start();
            String incoming = endpoint(ingress);
            String route = "/api/nodes/a/metrics?metric=heap_used_bytes&days=30";
            PlatformTest.await(() -> {
                var observed = PlatformTest.http(incoming, "/api/nodes", PlatformTest.TOKEN, null, null);
                if (observed.status != 200) return false;
                var list = Model.JSON.readTree(observed.text);
                if (list.path("nodes").size() != 3) return false;
                for (var node : list.path("nodes")) if (!"HEALTHY".equals(node.path("state").asText())) return false;
                return list.path("ratisNodeMetrics").asBoolean();
            });
            PlatformTest.await(() -> {
                var local = PlatformTest.http(endpoint(selected), route, PlatformTest.TOKEN, null, null);
                return local.status == 200 && !Model.JSON.readTree(local.text).path("buckets").isEmpty();
            });
            var history = get(incoming, route);
            assertEquals("a", history.path("nodeId").asText());
            assertEquals("NODE_LOCAL", history.path("coverage").asText());
            assertEquals("GAUGE", history.path("kind").asText());
            assertTrue(history.path("buckets").get(0).path("latest").asLong() > 0);
            assertEquals("c", get(incoming, route.replace("/a/", "/c/")).path("nodeId").asText());
            assertEquals(403, PlatformTest.http(incoming, route, VIEWER_TOKEN, null, null).status);
            assertEquals(404, PlatformTest.http(incoming, route.replace("/a/", "/unknown/"),
                    PlatformTest.TOKEN, null, null).status);
            assertEquals(400, PlatformTest.http(incoming, route.replace("days=30", "days=31"),
                    PlatformTest.TOKEN, null, null).status);
            assertEquals(400, PlatformTest.http(incoming, route.replace("heap_used_bytes", "pending_transactions"),
                    PlatformTest.TOKEN, null, null).status);

            selected.close();
            // Routing to a still-live lease can outlast the HTTP client's read timeout.
            PlatformTest.await(a.cluster.leaseMillis + 8_000, () -> {
                for (var node : get(incoming, "/api/nodes").path("nodes")) {
                    if ("a".equals(node.path("id").asText())) {
                        String state = node.path("state").asText();
                        return "STOPPED".equals(state) || "STALE".equals(state);
                    }
                }
                return false;
            });
            var unavailable = PlatformTest.http(incoming, route, PlatformTest.TOKEN, null, null);
            assertEquals(503, unavailable.status, unavailable.text);
            assertEquals("WORKSPACE_METRICS_NODE_UNAVAILABLE", Model.JSON.readTree(unavailable.text).path("code").asText());
            assertEquals("b", get(incoming, route.replace("/a/", "/b/")).path("nodeId").asText());
        }
    }

    private static Map<String, Object> metricStatus(String generation, int taskPending, int subscriptionPending) {
        return Map.of("run_state", "RUNNING", "generation", generation, "pending_transactions", taskPending,
                "subscriptions", List.of(Map.of("id", "pg", "pendingTransactions", subscriptionPending)));
    }

    @Test
    void cancelsAnActiveValidationThroughAnotherEndpoint() throws Exception {
        Map<String, Integer> peers;
        try (var a = socket(); var b = socket(); var c = socket()) {
            peers = Map.of("a", a.getLocalPort(), "b", b.getLocalPort(), "c", c.getLocalPort());
        }
        var a = config("a", peers);
        var b = config("b", peers);
        var workers = new PlatformTest.Workers();
        var validationStarted = new java.util.concurrent.CountDownLatch(1);
        var backend = new TaskBackend() {
            @Override public Map<String, Object> status(TaskDefinition task) {
                return Map.of("run_state", "RUNNING", "error_count", 0);
            }

            @Override public Map<String, Object> validateRows(TaskDefinition task, Path reports,
                                                              ValidationRequest request, boolean retry) throws Exception {
                validationStarted.countDown();
                Thread.sleep(15_000);
                return Map.of("code", "VALIDATION_FINISHED");
            }
        };
        try (var ownerTasks = new TaskService(a, backend, workers);
             var entryTasks = new TaskService(b, backend, new PlatformTest.Workers());
             var owner = new ConsoleServer(a, ownerTasks);
             var entry = new ConsoleServer(b, entryTasks)) {
            ownerTasks.create(Model.JSON.writeValueAsString(PlatformTest.task("orders")), "create_validation_orders");
            ownerTasks.command("orders", "START", PlatformTest.revision(ownerTasks, "orders"), "start_validation_orders", -1);
            owner.start();
            entry.start();
            PlatformTest.await(() -> workers.active.get() == 1);
            String actions = "/api/tasks/orders/actions";
            String receipts = "/api/tasks/orders/recovery-receipts/";
            String validation = Model.JSON.writeValueAsString(Map.of("action", "VALIDATE", "validation", Map.of("targets", List.of("pg")),
                    "expectedRevision", PlatformTest.revision(ownerTasks, "orders")));
            post(endpoint(owner), actions, validation, "ratis_validation_parent", 202);
            PlatformTest.await(() -> validationStarted.getCount() == 0
                    && "ACCEPTED".equals(get(endpoint(entry), receipts + "ratis_validation_parent").path("status").asText()));
            String revision = PlatformTest.revision(ownerTasks, "orders");
            String stop = Model.JSON.writeValueAsString(Map.of("action", "STOP", "expectedRevision", revision));
            assertEquals("OPERATION_PENDING", post(endpoint(entry), actions, stop, "ratis_validation_stop", 409).path("code").asText());
            String cancel = Model.JSON.writeValueAsString(Map.of("action", "VALIDATE_CANCEL", "expectedRevision", revision));
            post(endpoint(entry), actions, cancel, "ratis_validation_cancel", 202);
            PlatformTest.await(() -> "SUCCEEDED".equals(get(endpoint(owner), receipts + "ratis_validation_cancel").path("status").asText())
                    && "FAILED".equals(get(endpoint(entry), receipts + "ratis_validation_parent").path("status").asText()));
            assertEquals("VALIDATION_CANCELLED", get(endpoint(entry), receipts + "ratis_validation_parent").path("code").asText());
            assertEquals("VALIDATION_CANCEL_REQUESTED", get(endpoint(owner), receipts + "ratis_validation_cancel").path("code").asText());
        }
    }

    private static void verifySharedBrowserSession(String first, String second) throws Exception {
        var client = HttpClient.newHttpClient();
        String route = "/api/session";
        var login = client.send(HttpRequest.newBuilder(URI.create(first + route)).header("Authorization", "Bearer " + VIEWER_TOKEN)
                .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, login.statusCode(), login.body());
        String cookie = login.headers().firstValue("Set-Cookie").orElseThrow().split(";", 2)[0];
        String csrf = Model.JSON.readTree(login.body()).path("csrfToken").asText();

        var remote = HttpRequest.newBuilder(URI.create(second + route)).header("Cookie", cookie).GET().build();
        var refreshed = client.send(remote, HttpResponse.BodyHandlers.ofString());
        assertEquals(200, refreshed.statusCode(), refreshed.body());
        var identity = Model.JSON.readTree(refreshed.body());
        assertEquals("orders-viewer", identity.path("id").asText());
        assertEquals("orders", identity.path("taskScope").path(0).asText());
        assertEquals(csrf, identity.path("csrfToken").asText());

        var logout = client.send(HttpRequest.newBuilder(URI.create(second + route + "/logout"))
                .header("Cookie", cookie).header("X-CSRF-Token", csrf).header("Origin", second)
                .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, logout.statusCode(), logout.body());
        var revoked = client.send(HttpRequest.newBuilder(URI.create(first + route)).header("Cookie", cookie).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(401, revoked.statusCode(), revoked.body());
    }

    private static void verifyRecoveryReceipt(String first, String second) throws Exception {
        String path = "/api/tasks/orders/recovery-receipts/ratis_recovery_receipt";
        var receipt = get(first, path);
        assertEquals(receipt, get(second, path));
        assertEquals("CONTROL_OPERATION", receipt.path("kind").asText());
        assertEquals("FAILURE_REVIEW", receipt.path("action").asText());
        assertEquals("REVISION_CHANGED", receipt.path("code").asText());
        assertEquals("pg", receipt.path("subscriptionId").asText());
        assertEquals("admin", receipt.path("actorId").asText());
        assertTrue(!receipt.path("createdAt").asText().isEmpty());
        assertEquals(403, PlatformTest.http(second, path, VIEWER_TOKEN, null, null).status);
        assertEquals(404, PlatformTest.http(second, path.replace("/orders/", "/invoices/"), PlatformTest.TOKEN, null, null).status);
        assertEquals(404, PlatformTest.http(second, path.replace("ratis_recovery_receipt", "ratis_remote_stop"),
                PlatformTest.TOKEN, null, null).status);
    }

    private static void verifyAudit(String first, String second, String stopRequest) throws Exception {
        String audit = "/api/cluster/audit";
        String hash = AuditStore.hash(stopRequest);
        var captured = get(first, audit);
        var sameWindow = get(second, audit + "?through=" + captured.path("through").asLong());
        assertEquals(captured.path("events"), sameWindow.path("events"));
        assertEquals(captured.path("throughHash"), sameWindow.path("throughHash"));
        int admitted = 0;
        boolean finished = false;
        for (var event : captured.path("events")) {
            if (!hash.equals(event.path("operationHash").asText())) continue;
            assertEquals("admin", event.path("actorId").asText());
            assertEquals("a", event.path("subjectId").asText());
            if ("RATIS_COMMAND_ADMITTED".equals(event.path("kind").asText())) admitted++;
            if ("RATIS_COMMAND_FINISHED".equals(event.path("kind").asText())
                    && "SUCCEEDED".equals(event.path("status").asText())) finished = true;
        }
        assertEquals(1, admitted);
        assertTrue(finished);
        assertTrue(!captured.toString().contains("source-secret") && !captured.toString().contains(stopRequest));
        var firstPage = get(first, audit + "?limit=2");
        var next = get(second, audit + "/export?limit=2&after=" + firstPage.path("next").asLong()
                + "&through=" + firstPage.path("through").asLong());
        assertEquals(firstPage.path("events").get(1).path("hash"), next.path("previousHash"));
        assertEquals(firstPage.path("throughHash"), next.path("throughHash"));
        assertEquals(403, PlatformTest.http(second, audit, VIEWER_TOKEN, null, null).status);
    }

    private static void verifySecurityAudit(String first, String second) throws Exception {
        String login = "ratis_denied_login";
        assertEquals(401, PlatformTest.http(first, "/api/session", "invalid-audit-token", "{}", login).status);
        String revision = get(second, "/api/accounts").path("revision").asText();
        String activation = "ratis_activate_accounts";
        // Local activation would fork the account directory on just one Ratis entry.
        var denied = post(second, "/api/accounts/activate",
                Model.JSON.writeValueAsString(Map.of("expectedRevision", revision)), activation, 409);
        assertEquals("RATIS_SHARED_ACCOUNT_REQUIRED", denied.path("code").asText());
        assertEquals(revision, get(second, "/api/accounts").path("revision").asText());
        String loginHash = AuditStore.hash(login);
        String activationHash = AuditStore.hash(activation);
        PlatformTest.await(() -> containsOriginAudit(get(second, "/api/cluster/audit"), loginHash, "HTTP_END", "b")
                && containsOriginAudit(get(first, "/api/cluster/audit"), activationHash, "HTTP_END", "c"));
        var trail = get(first, "/api/cluster/audit");
        for (var event : trail.path("events")) {
            if (activationHash.equals(event.path("clientRequestHash").asText()))
                assertFalse("ACCOUNT_COMMITTED".equals(event.path("kind").asText()));
        }
        assertTrue(!trail.toString().contains("invalid-audit-token"));
        assertTrue(!trail.toString().contains(login));
    }

    private static boolean containsOriginAudit(JsonNode audit, String hash, String kind, String node) {
        int matches = 0;
        for (var event : audit.path("events")) {
            if (!hash.equals(event.path("clientRequestHash").asText()) || !kind.equals(event.path("kind").asText())
                    || !node.equals(event.path("originNodeId").asText())) continue;
            assertTrue(event.path("originSequence").asLong() > 0);
            assertEquals(64, event.path("originHash").asText().length());
            matches++;
        }
        return matches == 1;
    }

    private static void verifyPlacement(String entry, String owner, TaskService origin, TaskService destination) throws Exception {
        var task = PlatformTest.task("placed");
        task.source.serverId = 910004;
        String request = "create_remote_task";
        String path = "/api/tasks/placed/control-commands/" + request;
        String body = Model.JSON.writeValueAsString(Map.of("config", task, "ownerNodeId", "c"));
        synchronized (destination) {
            var queued = post(entry, "/api/tasks", body, request, 202);
            assertEquals("QUEUED", queued.path("phase").asText());
            assertEquals("c", queued.path("ownerNodeId").asText());
            assertEquals(queued, post(entry, "/api/tasks", body, request, 202));
            assertEquals("TASK_EXISTS", post(entry, "/api/tasks", body, "duplicate_new_task", 409).path("code").asText());
            assertEquals(queued, get(entry, path));
        }
        PlatformTest.await(() -> "SUCCEEDED".equals(get(entry, path).path("phase").asText()));
        assertEquals(get(entry, path), get(owner, path));
        assertEquals("STOPPED", destination.view("placed").get("desired"));
        assertTrue(!origin.ownerDocuments().containsKey("placed"));
        var detail = get(entry, "/api/tasks/placed");
        assertEquals("c", detail.path("ownerNodeId").asText());
        assertEquals("STOPPED", detail.path("desired").asText());
        PlatformTest.await(() -> hasPublishedRevision(entry, "/api/tasks/placed/configuration", PlatformTest.revision(destination, "placed")));

        var rejectedTask = PlatformTest.task("retry_placement");
        rejectedTask.source.serverId = 910005;
        rejectedTask.targets.getFirst().mappings.put("retry_placement", "invoices");
        String candidate = "/api/tasks/retry_placement/control-commands/";
        String conflicting = Model.JSON.writeValueAsString(Map.of("config", rejectedTask, "ownerNodeId", "c"));
        post(entry, "/api/tasks", conflicting, "conflicting_placement", 202);
        PlatformTest.await(() -> "REJECTED".equals(get(entry, candidate + "conflicting_placement").path("phase").asText()));
        assertEquals("DESTINATION_OVERLAP", get(entry, candidate + "conflicting_placement").path("code").asText());
        rejectedTask.targets.getFirst().mappings.put("retry_placement", "retry_placement");
        String corrected = Model.JSON.writeValueAsString(Map.of("config", rejectedTask, "ownerNodeId", "c"));
        post(entry, "/api/tasks", corrected, "retry_valid_placement", 202);
        PlatformTest.await(() -> "SUCCEEDED".equals(get(entry, candidate + "retry_valid_placement").path("phase").asText()));
    }

    private PlatformConfig config(String node, Map<String, Integer> peers) {
        var helper = new PlatformTest();
        helper.directory = directory.resolve(node);
        PlatformConfig result = helper.config();
        result.authToken = null;
        result.sessions.secureCookie = false;
        var viewer = PlatformTest.user("orders-viewer", PlatformConfig.Role.VIEWER, VIEWER_TOKEN);
        viewer.taskIds = List.of("orders");
        result.users.add(PlatformTest.user("admin", PlatformConfig.Role.ADMIN, PlatformTest.TOKEN));
        result.users.add(viewer);
        result.cluster = new ClusterConfig();
        result.cluster.id = "routed-control";
        result.cluster.nodeId = node;
        result.cluster.heartbeatMillis = 200;
        result.cluster.leaseMillis = 5000;
        result.cluster.ratis = new ClusterConfig.Ratis();
        result.cluster.ratis.peers = peers;
        byte[] key = new byte[32];
        key[0] = 17;
        result.cluster.ratis.commandKey = Base64.getEncoder().encodeToString(key);
        return result;
    }

    private static void assertAdmissionRefused(TaskService tasks, PipelineConfig candidate, String code) throws Exception {
        String id = candidate.pipelineId;
        tasks.create(Model.JSON.writeValueAsString(candidate), "create_" + id);
        tasks.command(id, "START", PlatformTest.revision(tasks, id), "start_" + id, -1);
        PlatformTest.await(() -> PlatformTest.operations(tasks, id).contains(code));
        assertEquals("STOPPED", tasks.view(id).get("desired"));
    }

    private static void verifyCatalog(String incoming, String alternate) throws Exception {
        String endpoint = "/api/cluster/tasks";
        var shared = get(incoming, endpoint).path("tasks");
        var peer = get(alternate, endpoint).path("tasks");
        assertEquals(2, shared.size());
        assertEquals(shared.size(), peer.size());
        for (int index = 0; index < shared.size(); index++) {
            assertEquals(shared.get(index).path("id"), peer.get(index).path("id"));
            assertEquals(shared.get(index).path("ownerNodeId"), peer.get(index).path("ownerNodeId"));
        }
        var orders = shared.get(0).path("id").asText().equals("orders") ? shared.get(0) : shared.get(1);
        assertEquals("a", orders.path("ownerNodeId").asText());
        assertEquals("STOPPED", orders.path("ownerState").asText());
        var first = get(incoming, endpoint + "?limit=1");
        assertEquals(1, first.path("tasks").size());
        String cursor = URLEncoder.encode(first.path("next").asText(), StandardCharsets.UTF_8);
        var second = get(alternate, endpoint + "?limit=1&after=" + cursor);
        assertEquals(1, second.path("tasks").size());
        assertTrue(second.path("next").isNull());
        assertEquals(Set.of("orders", "invoices"), Set.of(first.path("tasks").get(0).path("id").asText(),
                second.path("tasks").get(0).path("id").asText()));
        var scopedView = PlatformTest.http(alternate, endpoint, VIEWER_TOKEN, null, null);
        assertEquals(200, scopedView.status);
        var scopedTasks = Model.JSON.readTree(scopedView.text).path("tasks");
        assertEquals(1, scopedTasks.size());
        assertEquals("orders", scopedTasks.get(0).path("id").asText());
        assertEquals(400, PlatformTest.http(alternate, endpoint + "?after=" + cursor, VIEWER_TOKEN, null, null).status);
    }

    private static void verifyKeyFailure(PlatformConfig configuration, PlatformTest.Backend backend,
                                         PlatformTest.Workers workers, String stopBody, String code) throws Exception {
        try (var ownerTask = tasks(configuration, backend, workers);
             var owner = new ConsoleServer(configuration, ownerTask)) {
            owner.start();
            String endpoint = endpoint(owner);
            PlatformTest.await(() -> {
                var response = PlatformTest.http(endpoint, "/api/nodes", PlatformTest.TOKEN, null, null);
                return response.status == 200 && code.equals(Model.JSON.readTree(response.text).path("localProblem").asText());
            });
            assertEquals(200, PlatformTest.http(endpoint, "/healthz", null, null, null).status);
            assertEquals(503, PlatformTest.http(endpoint, "/readyz", null, null, null).status);
            assertEquals(code, post(endpoint, "/api/tasks/orders/actions", stopBody, "invalid_ratis_key", 409)
                    .path("code").asText());
            assertEquals("RUNNING", ownerTask.view("orders").get("desired"));
            assertEquals(1, workers.starts.get());
            assertEquals(0, workers.active.get());
        }
    }

    private static ServerSocket socket() throws Exception {
        return new ServerSocket(0, 10, InetAddress.getByName("127.0.0.1"));
    }

    private static TaskService tasks(PlatformConfig configuration, PlatformTest.Backend backend,
                                     PlatformTest.Workers workers) throws Exception {
        return new TaskService(configuration, backend, workers);
    }

    private static String endpoint(ConsoleServer server) {
        return "http://127.0.0.1:" + server.port();
    }

    private static JsonNode post(String endpoint, String route, String body, String id, int expected) throws Exception {
        var response = PlatformTest.http(endpoint, route, PlatformTest.TOKEN, body, id);
        assertEquals(expected, response.status, response.text);
        return Model.JSON.readTree(response.text);
    }

    private static JsonNode put(String endpoint, String route, String body, String id) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(endpoint + route))
                .header("Authorization", "Bearer " + PlatformTest.TOKEN)
                .header("Content-Type", "application/json").header("X-Request-ID", id)
                .PUT(HttpRequest.BodyPublishers.ofString(body)).build();
        var response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
        assertEquals(202, response.statusCode(), response.body());
        return Model.JSON.readTree(response.body());
    }

    private static boolean hasPublishedRevision(String endpoint, String route, String revision) throws Exception {
        var response = PlatformTest.http(endpoint, route, PlatformTest.TOKEN, null, null);
        return response.status == 200 && revision.equals(Model.JSON.readTree(response.text).path("revision").asText());
    }

    private static JsonNode get(String endpoint, String route) throws Exception {
        var response = PlatformTest.http(endpoint, route, PlatformTest.TOKEN, null, null);
        assertTrue(response.status == 200, response.text);
        return Model.JSON.readTree(response.text);
    }
}
