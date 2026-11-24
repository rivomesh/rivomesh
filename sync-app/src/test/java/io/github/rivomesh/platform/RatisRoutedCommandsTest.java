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
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RatisRoutedCommandsTest {
    private static final String VIEWER_TOKEN = "scoped-ratis-catalog-viewer-test-token";
    @TempDir Path directory;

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
        post(second, "/api/accounts/activate", Model.JSON.writeValueAsString(Map.of("expectedRevision", revision)), activation, 200);
        String loginHash = AuditStore.hash(login);
        String activationHash = AuditStore.hash(activation);
        PlatformTest.await(() -> containsOriginAudit(get(second, "/api/cluster/audit"), loginHash, "HTTP_END", "b")
                && containsOriginAudit(get(first, "/api/cluster/audit"), activationHash, "ACCOUNT_COMMITTED", "c"));
        var trail = get(first, "/api/cluster/audit");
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
