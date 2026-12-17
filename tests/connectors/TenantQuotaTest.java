package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static io.github.rivomesh.platform.TenantDirectory.Quota.*;

import static io.github.rivomesh.platform.AccountManagementTest.*;
import static org.junit.jupiter.api.Assertions.*;

class TenantQuotaTest {
    @TempDir Path dir;

    @Test void rejectedMembershipDoesNotChangePolicyAndFileRetriesChargeOnlyCommittedVersions() throws Exception {
        var fixture = new AccountManagementTest();
        fixture.directory = dir;
        var config = fixture.config();
        Path root = Path.of(config.dataDirectory);
        try (var tasks = fixture.service(config)) {
            activate(tasks);
            change(tasks,ROOT,"CREATE",null,user(tasks,"reader","MEMBER",OP),"create_file_reader");
        }
        Files.createDirectories(root.resolve("connections"));
        Files.createDirectories(root.resolve("managed-files"));
        Path stage = dir.resolve("stage");
        TenantMigration.rehearse(root,stage,"legacy-admin",TenantDirectory.Login.TOKEN);
        Files.write(root.resolve("controller.json"),Files.readAllBytes(stage.resolve("controller.candidate")));
        try (var tasks = fixture.service(config); var server = new ConsoleServer(config,tasks)) {
            server.start();
            String base = "http://127.0.0.1:"+server.port(), policy = "/api/platform/tenants/default";
            String revision = revision(tasks);
            var edit = request(revision).put("name","Default").put("status","ACTIVE");
            edit.putArray("loginMethods").add("TOKEN");
            var members = edit.putObject("members");
            members.putArray("legacy-admin").add("TENANT_ADMIN");
            members.putArray("reader").add("FILE_MANAGER");
            var limits = edit.putObject("quotas").put("MEMBERS",1).put("FILES",1).put("FILE_BYTES",8);
            var rejected = http(base,"PUT",policy,ROOT,edit.toString(),"quota_rejected");
            assertEquals(409,rejected.status,rejected.json.toString());
            assertTrue(rejected.json.toString().contains("TENANT_QUOTA_MEMBERS"));
            assertEquals(revision,revision(tasks));
            limits.put("MEMBERS",2);
            var saved = http(base,"PUT",policy,ROOT,edit.toString(),"quota_accepted");
            assertEquals(200,saved.status,saved.json.toString());
            var session = http(base,"GET","/api/session",OP,null,null).json;
            var client = HttpClient.newHttpClient();
            var handler = HttpResponse.BodyHandlers.ofString();
            String files = base+"/api/tenants/default/managed-files";
            var csv = Model.JSON.createObjectNode().put("kind","CSV").put("name","first.csv").put("base64","YSxiCg==");
            var call = HttpRequest.newBuilder(URI.create(files))
                    .header("Authorization","Bearer "+OP).header("Content-Type","application/json")
                    .header("X-Authorization-Revision",session.at("/tenantChoices/0/revision").asText())
                    .header("X-Request-ID","create_csv_one").POST(HttpRequest.BodyPublishers.ofString(csv.toString()));
            var one = call.build();
            var two = call.setHeader("X-Request-ID","create_csv_two").build();
            var first = client.sendAsync(one,handler);
            var second = client.sendAsync(two,handler);
            var winner = first.join().statusCode() == 201;
            var created = winner ? first.join() : second.join();
            var excess = winner ? second.join() : first.join();
            assertEquals(201,created.statusCode(),created.body());
            assertEquals(409,excess.statusCode(),excess.body());
            // The concurrent attempt may see a stale account revision. With a fresh
            // principal the same rejected request must still fail on the quota.
            var repeated = client.send(winner ? two : one,handler);
            assertEquals(409,repeated.statusCode(),repeated.body());
            assertTrue(repeated.body().contains("TENANT_QUOTA_FILES"),repeated.body());
            assertEquals(created.body(),client.send(winner ? one : two,handler).body());
            call.uri(URI.create(files+"/"+Model.JSON.readTree(created.body()).required("id").asText()+"/versions"));
            for (int version = 1; version <= 2; version++) {
                var body = csv.put("expectedVersion",version);
                var result = client.send(call.POST(HttpRequest.BodyPublishers.ofString(body.toString())).build(),handler);
                assertEquals(version == 1 ? 201 : 409,result.statusCode(),result.body());
                if (version == 2) assertTrue(result.body().contains("TENANT_QUOTA_FILE_BYTES"));
            }
            assertEquals(2,Model.JSON.readTree(client.send(call.GET().build(),handler).body()).size());
        }
    }

    @Test void failedAttemptsReleasePendingSlotsWhileSuccessfulStartsRetainThem() {
        var task = new TaskService.Control();
        var operation = new TaskService.Operation();
        operation.action = "START";
        task.operations.add(operation);
        assertTrue(TaskService.reservesTenantSlot(task));
        operation.status = "FAILED";
        assertFalse(TaskService.reservesTenantSlot(task));
        operation.action = "RESUME";
        operation.status = "PENDING";
        assertTrue(TaskService.reservesTenantSlot(task));
        operation.status = "SUCCEEDED";
        task.desired = "RUNNING";
        assertTrue(TaskService.reservesTenantSlot(task));
        task.desired = "PAUSED";
        assertFalse(TaskService.reservesTenantSlot(task));
    }

    @Test void disabledQueriesAndTestsRejectBeforeNetworkIoButAllowCancellation() throws Exception {
        var fixture = new AccountManagementTest();
        fixture.directory = dir;
        var config = fixture.config();
        Path root = Path.of(config.dataDirectory);
        try (var tasks = fixture.service(config)) {
            activate(tasks);
            change(tasks,ROOT,"CREATE",null,user(tasks,"reader","MEMBER",OP),"create_reader");
            var grants = request(revision(tasks));
            var rows = grants.putArray("grants");
            for (String permission : List.of("WORKSPACE_WRITE_SUBMIT","CONNECTION_TEST"))
                rows.addObject().put("permission",permission).put("scope","ALL").putArray("resourceIds");
            change(tasks,ROOT,"DIRECT_GRANTS_SAVE","reader",grants,"grant_reader");
        }
        Files.createDirectories(root.resolve("managed-files"));
        String revision;
        try (var store = new ConnectionRegistry(root.resolve("connections"),null,null,()->{})) {
            var input = Model.JSON.createObjectNode().put("id","reporting").put("name","Reports").put("product","POSTGRESQL")
                    .put("endpoint","jdbc:postgresql://127.0.0.1:1/reporting").put("username","writer").put("credential","fixture");
            input.putObject("roles").putObject("SINK").put("businessSchema","public");
            revision = store.save(null,input).get("revision").toString();
        }
        Path stage = dir.resolve("stage");
        TenantMigration.rehearse(root,stage,"legacy-admin",TenantDirectory.Login.TOKEN);
        Files.write(root.resolve("controller.json"),Files.readAllBytes(stage.resolve("controller.candidate")));
        try (var tasks = fixture.service(config); var server = new ConsoleServer(config,tasks)) {
            server.start();
            String base = "http://127.0.0.1:"+server.port(), url = base+"/api/tenants/default/connections/reporting/";
            var edit = request(revision(tasks)).put("name","Default").put("status","ACTIVE");
            edit.putArray("loginMethods").add("TOKEN");
            var members = edit.putObject("members");
            members.putArray("legacy-admin").add("TENANT_ADMIN");
            members.putArray("reader").add("DATA_WRITER").add("CONNECTION_ADMIN");
            edit.putObject("quotas").put("CONCURRENT_QUERIES",0).put("CONCURRENT_PROBES",0);
            var saved = http(base,"PUT","/api/platform/tenants/default",ROOT,edit.toString(),"quota_disabled");
            assertEquals(200,saved.status,saved.json.toString());
            var session = http(base,"GET","/api/session",OP,null,null).json;
            var client = HttpClient.newHttpClient();
            var handler = HttpResponse.BodyHandlers.ofString();
            var call = HttpRequest.newBuilder().header("Authorization","Bearer "+OP).header("Content-Type","application/json")
                    .header("X-Authorization-Revision",session.at("/tenantChoices/0/revision").asText());
            var payload = Model.JSON.createObjectNode().put("expectedRevision",revision);
            var test = client.send(call.uri(URI.create(url+"test")).POST(HttpRequest.BodyPublishers.ofString(
                    payload.deepCopy().put("role","SINK").toString())).build(),handler);
            assertTrue(test.body().contains("TENANT_QUOTA_CONCURRENT_PROBES"),test.body());
            var catalog = client.send(call.uri(URI.create(url+"query-catalog?revision="+revision)).GET().build(),handler);
            assertTrue(catalog.body().contains("TENANT_QUOTA_CONCURRENT_QUERIES"),catalog.body());
            payload.put("queryId",UUID.randomUUID().toString());
            var sql = payload.deepCopy().put("sql","SELECT id FROM public.reports").put("limit",1);
            var query = client.send(call.uri(URI.create(url+"query")).POST(HttpRequest.BodyPublishers.ofString(sql.toString())).build(),handler);
            assertTrue(query.body().contains("TENANT_QUOTA_CONCURRENT_QUERIES"),query.body());
            var cancel = client.send(call.uri(URI.create(url+"query/cancel")).POST(HttpRequest.BodyPublishers.ofString(payload.toString())).build(),handler);
            assertEquals(200,cancel.statusCode(),cancel.body());
        }
    }

    @Test void cancelledRequestStillCountsUntilQueryWorkerLeavesJdbc() throws Exception {
        var gate = new TenantInFlight();
        var scope = new ConnectionQuery.Scope("reader",PlatformConfig.Role.VIEWER,"db","rev","node",null);
        var tables = Map.of(new BoundedSelect.Table("reports","rows"),
                Map.of("id",new BoundedSelect.Column(BoundedSelect.Type.INTEGER,false)));
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var profile = new NativeQueryProfile(NativeQueryProfile.provider("POSTGRESQL"),"report_db","cw10_reader",tables,()->{
            entered.countDown();
            try { release.await(5,TimeUnit.SECONDS); }
            catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
            throw new java.sql.SQLException("fixture");
        });
        var id = UUID.randomUUID();
        try (var service = new ConnectionQuery((key,action)->true,key->profile,event->{})) {
            var result = CompletableFuture.runAsync(()->{
                try (var permit = gate.reserve("north",CONCURRENT_QUERIES,1L)) {
                    var fail = assertThrows(ConnectionQuery.Failure.class,()->service.execute(scope,id,
                            "SELECT id FROM reports.rows",List.of(),1,()->{},null,null,permit));
                    assertEquals(ConnectionQuery.Code.CANCELLED,fail.code());
                }
            });
            try {
                assertTrue(entered.await(3,TimeUnit.SECONDS));
                assertTrue(service.cancel(scope,id));
                result.get(2,TimeUnit.SECONDS);
                assertThrows(TaskService.Conflict.class,()->gate.reserve("north",CONCURRENT_QUERIES,1L));
                try (var other = gate.reserve("south",CONCURRENT_QUERIES,1L);
                     var probe = gate.reserve("north",CONCURRENT_PROBES,1L)) {
                    assertThrows(TaskService.Conflict.class,()->gate.reserve("north",CONCURRENT_PROBES,1L));
                }
            } finally { release.countDown(); }
            long deadline = System.nanoTime()+TimeUnit.SECONDS.toNanos(2);
            while (true) {
                try (var free = gate.reserve("north",CONCURRENT_QUERIES,1L)) { break; }
                catch (TaskService.Conflict busy) {
                    if (System.nanoTime() > deadline) throw busy;
                    Thread.sleep(5);
                }
            }
        }
        var closed = gate.reserve("north",CONCURRENT_PROBES,1L);
        closed.close();
        assertThrows(IllegalStateException.class,closed::transfer);
    }
}
