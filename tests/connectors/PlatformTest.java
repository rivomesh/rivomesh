package io.github.rivomesh.platform;

import io.github.rivomesh.cdc.TargetProduct;
import io.github.rivomesh.cdc.GaussTargetProfile;
import io.github.rivomesh.cdc.PipelineFailure.Phase;
import io.github.rivomesh.*;
import io.github.rivomesh.cdc.JdbcSink;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.*;
import java.net.*;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

class PlatformTest {
    @TempDir Path directory;
    @Test void automaticDdlScansLeaveControlsAndValidationAvailable() throws Exception {
        var started = new CountDownLatch(2);
        var release = new CountDownLatch(1);
        try (var service = new TaskService(config(),new Backend(),new Workers())) {
            var automatic = service.executorFor(false,true);
            try {
                for (int i=0;i<2;i++) automatic.execute(() -> {
                    started.countDown();
                    try { release.await(); }
                    catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
                });
                assertTrue(started.await(5,TimeUnit.SECONDS));
                assertThrows(RejectedExecutionException.class,()->automatic.execute(()->fail("unexpected scan")));
                assertTrue(service.executorFor(true,false).submit(()->true).get(5,TimeUnit.SECONDS));
                assertTrue(service.executorFor(false,false).submit(()->true).get(5,TimeUnit.SECONDS));
            } finally {
                release.countDown();
            }
        }
    }

    static final String TOKEN="platform-test-token-at-least-24-characters";
    static PlatformConfig.User user(String id,PlatformConfig.Role role,String token){PlatformConfig.User user=new PlatformConfig.User();user.id=id;user.role=role;user.token=token;return user;}
    PlatformConfig config() { return config(directory); }
    static PlatformConfig config(Path directory) {
        PlatformConfig c=new PlatformConfig();c.port=0;c.authToken=TOKEN;c.pollMillis=100;
        c.tasksDirectory=directory.resolve("tasks").toString();c.dataDirectory=directory.resolve("data").toString();return c;
    }
    static PipelineConfig task(String id) {
        PipelineConfig c=new PipelineConfig();c.pipelineId=id;c.source.host="mysql";c.source.database=id;
        c.source.username="source-user";c.source.password="source-secret";c.source.serverId=910001;c.databases.add(id);
        c.journal.mode="EXTERNAL";c.journal.url="jdbc:postgresql://journal/test";c.journal.username="journal-user";
        c.journal.namespace="journal_"+id;
        PipelineConfig.Target target=new PipelineConfig.Target();target.id="pg";target.product=TargetProduct.PROVIDED_JDBC;
        target.url="jdbc:postgresql://gaussdb:5432/test?password=url-secret";
        target.username="target-user";target.password="target-secret";target.mappings.put(id,id);
        target.metadataSchema="sync_meta";c.targets.add(target);return c;
    }
    static final class Backend implements TaskBackend {
        final Map<String,Map<String,Object>> states=new ConcurrentHashMap<>();
        final AtomicInteger pauses=new AtomicInteger(),resumes=new AtomicInteger();
        synchronized void initialize(String id){Map<String,Object> state=new LinkedHashMap<>();state.put("run_state","RUNNING");state.put("error_count",0L);state.put("capture_gtid","uuid:1");state.put("required_gtid","uuid:1");states.put(id,state);}
        public synchronized Map<String,Object> status(TaskDefinition c){return new LinkedHashMap<>(states.getOrDefault(c.jobId,Collections.emptyMap()));}
        public synchronized Map<String,Object> pause(TaskDefinition c){Map<String,Object> s=states.get(c.jobId);if(!"PAUSED".equals(s.get("run_state"))){s.put("run_state","PAUSED");s.put("error_count",((Number)s.get("error_count")).longValue()+1);pauses.incrementAndGet();}return Collections.emptyMap();}
        public synchronized void resume(TaskDefinition c,long generation){Map<String,Object>s=states.get(c.jobId);if(((Number)s.get("error_count")).longValue()!=generation)throw new IllegalStateException("ERROR_GENERATION_CHANGED");s.put("run_state","READY");resumes.incrementAndGet();}
        public Map<String,Object> check(TaskDefinition c){return Collections.singletonMap("tables",3);}
    }
    static final class Workers implements TaskWorker.Factory {
        final AtomicInteger starts=new AtomicInteger(),active=new AtomicInteger();
        public TaskWorker start(Path config,Path log,int heap){starts.incrementAndGet();active.incrementAndGet();return new TaskWorker(){volatile boolean alive=true;public boolean alive(){return alive;}public int exitCode(){return 1;}public void stop(){if(alive){alive=false;active.decrementAndGet();}}};}
    }
    interface Condition{boolean get()throws Exception;}
    static void await(Condition condition) throws Exception {
        await(8_000, condition);
    }
    static void await(long timeoutMillis, Condition condition) throws Exception {
        long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        while (System.nanoTime() < end) {
            if (condition.get()) return;
            Thread.sleep(30);
        }
        fail("Timed out after " + timeoutMillis + " ms");
    }
    static String revision(TaskService service,String id){return(String)service.view(id).get("revision");}
    static String operations(TaskService service,String id){return service.view(id).get("operations").toString();}

    @Test void commandsAreDurableIdempotentAndRejectStaleRequests()throws Exception{
        Backend backend=new Backend();Workers workers=new Workers();PlatformConfig c=config();
        try(TaskService service=new TaskService(c,backend,workers)){
            String yaml=Model.JSON.writeValueAsString(task("sales"));
            service.create(yaml,"create_sales");service.create(yaml,"create_sales");assertEquals(1,((List<?>)service.list().get("tasks")).size());
            assertThrows(TaskService.Conflict.class,()->service.create(yaml+" ","create_sales"));
            backend.initialize("sales");String initial=revision(service,"sales");
            service.command("sales","START",initial,"start_sales",-1);
            await(()->workers.active.get()==1);
            service.command("sales","START",initial,"start_sales",-1);assertEquals(1,workers.starts.get());
            assertThrows(TaskService.Conflict.class,()->service.command("sales","STOP",initial,"stale_stop",-1));
            service.command("sales","PAUSE",revision(service,"sales"),"pause_sales",-1);
            await(()->backend.pauses.get()==1&&operations(service,"sales").contains("SHARED_PAUSED"));assertEquals(0,workers.active.get());
            service.command("sales","RESUME",revision(service,"sales"),"resume_sales",0);
            await(()->operations(service,"sales").contains("ERROR_GENERATION_CHANGED"));assertEquals(0,backend.resumes.get());
            service.command("sales","RESUME",revision(service,"sales"),"resume_newer",1);
            await(()->workers.active.get()==1&&backend.resumes.get()==1);
            String publicView=Model.JSON.writeValueAsString(service.list());
            assertFalse(publicView.contains("source-secret"));assertFalse(publicView.contains("target-secret"));assertFalse(publicView.contains("url-secret"));
        }
        assertEquals(0,workers.active.get());
        try(TaskService restarted=new TaskService(c,backend,workers)){await(()->workers.active.get()==1);assertEquals("RUNNING",restarted.view("sales").get("desired"));}
    }
    @Test void collisionChecksAndCorruptStateDoNotStartUnsafeTasks()throws Exception{
        PlatformConfig c=config();Backend backend=new Backend();Workers workers=new Workers();
        try(TaskService service=new TaskService(c,backend,workers)){
            PipelineConfig a=task("one");service.create(Model.JSON.writeValueAsString(a),"create_one");
            PipelineConfig b=task("two");b.source.serverId++ ;b.targets.getFirst().mappings.put(b.pipelineId,"one");
            assertEquals("DESTINATION_OVERLAP",assertThrows(TaskService.Conflict.class,()->service.create(Model.JSON.writeValueAsString(b),"create_two")).getMessage());
            b.targets.getFirst().mappings.put(b.pipelineId,"two");b.source.serverId=a.source.serverId;
            assertEquals("REPLICATION_SERVER_ID_COLLISION",assertThrows(TaskService.Conflict.class,()->service.create(Model.JSON.writeValueAsString(b),"create_two")).getMessage());
            assertThrows(TaskService.Conflict.class,()->new TaskService(c,backend,workers));
        }
        Files.write(directory.resolve("data/controller.json"),"invalid-json".getBytes(StandardCharsets.UTF_8));
        assertThrows(Exception.class,()->new TaskService(c,backend,workers));assertEquals(0,workers.starts.get());
    }

    @Test void checkRecordsItsExecutorAndStartRespectsTheMaintenanceHold() throws Exception {
        Backend backend = new Backend();
        Workers workers = new Workers();
        backend.initialize("maintenance");
        backend.states.get("maintenance").put("run_state", "MAINTENANCE");
        try (TaskService service = new TaskService(config(), backend, workers)) {
            service.create(Model.JSON.writeValueAsString(task("maintenance")), "create_maintenance");
            service.command("maintenance", "START", revision(service, "maintenance"), "start_maintenance", -1);
            await(() -> operations(service, "maintenance").contains(io.github.rivomesh.cdc.TargetDataMaintenance.activeError("MAINTENANCE", null)));
            assertEquals("STOPPED", service.view("maintenance").get("desired"));
            assertEquals(0, workers.starts.get());
            service.command("maintenance", "CHECK", revision(service, "maintenance"), "check_maintenance", -1);
            await(() -> operations(service, "maintenance").contains("checkExecution"));
            var operations = Model.JSON.valueToTree(service.view("maintenance").get("operations"));
            var checking = operations.get(operations.size() - 1);
            assertEquals("CHECK", checking.path("action").asText());
            assertEquals("local", checking.path("result").path("checkExecution").path("nodeId").asText());
            assertEquals(checking.path("finishedAt"), checking.path("result").path("checkExecution").path("observedAt"));
        }
    }
    @Test void distributedGaussSourceFailureBlocksAutomaticRestartAndSurfacesTheCheckCode() throws Exception {
        String code = GaussTargetProfile.DISTRIBUTED_SOURCE_UNQUALIFIED;
        AtomicInteger starts = new AtomicInteger();
        TaskBackend backend = new TaskBackend() {
            public Map<String,Object> status(TaskDefinition task) { return Map.of(); }
            public Map<String,Object> check(TaskDefinition task) { throw new IllegalStateException(code); }
        };
        TaskWorker.Factory workers = (file, log, heap) -> {
            starts.incrementAndGet();
            return new TaskWorker() {
                public boolean alive() { return false; }
                public int exitCode() { return 1; }
                public void stop() {}
                public Diagnostic diagnostic() { return new Diagnostic(Phase.SOURCE_CONNECT, code); }
            };
        };
        try (TaskService service = new TaskService(config(), backend, workers)) {
            String id = "blocked-startup";
            service.create(Model.JSON.writeValueAsString(task(id)), "create_blocked_startup");
            service.command(id, "START", revision(service,id), "start_blocked_startup", -1);
            await(() -> "START_BLOCKED".equals(service.view(id).get("workerState")));
            assertEquals("RUNNING", service.view(id).get("desired"));

            service.command(id, "CHECK", revision(service,id), "check_blocked_startup", -1);
            await(() -> operations(service,id).contains(code));
            var task = Model.JSON.valueToTree(service.view(id));
            assertEquals(code, task.path("status").path("worker_error_code").asText());
            assertEquals(code, task.path("operations").get(1).path("code").asText());
            assertEquals(1, starts.get());

            service.command(id, "START", revision(service,id), "retry_blocked_startup", -1);
            await(() -> starts.get()==2 && "START_BLOCKED".equals(service.view(id).get("workerState")));
        }
    }

    @Test void workerCapacityQueuesTasksWithoutExceedingTheConfiguredBudget()throws Exception{
        PlatformConfig c=config();c.maxRunningTasks=1;Backend backend=new Backend();Workers workers=new Workers();
        try(TaskService service=new TaskService(c,backend,workers)){
            PipelineConfig a=task("first"),b=task("second");b.source.serverId++;
            service.create(Model.JSON.writeValueAsString(a),"create_first");service.create(Model.JSON.writeValueAsString(b),"create_second");
            service.command("first","START",revision(service,"first"),"start_first",-1);
            await(()->workers.active.get()==1);
            service.command("second","START",revision(service,"second"),"start_second",-1);
            await(()->"QUEUED".equals(service.view("second").get("workerState")));assertEquals(1,workers.active.get());
            service.command("first","STOP",revision(service,"first"),"stop_first",-1);
            await(()->"RUNNING".equals(service.view("second").get("workerState")));assertEquals(1,workers.active.get());
        }
        assertEquals(0,workers.active.get());
    }
    @Test void persistedSourceFaultFreesSlotAndExplicitResumeCanReacquireIt() throws Exception {
        PlatformConfig c = config();
        c.maxRunningTasks = 1;
        Backend backend = new Backend();
        Workers workers = new Workers();
        String blocked = "blocked", waiting = "waiting";
        backend.initialize(blocked);
        try (TaskService service = new TaskService(c, backend, workers)) {
            PipelineConfig next = task(waiting);
            next.source.serverId++;
            service.create(Model.JSON.writeValueAsString(task(blocked)), "create_blocked");
            service.create(Model.JSON.writeValueAsString(next), "create_waiting");
            service.command(blocked, "START", revision(service, blocked), "start_blocked", -1);
            await(() -> Boolean.TRUE.equals(service.view(blocked).get("workerSlotOccupied")));
            service.command(waiting, "START", revision(service, waiting), "start_waiting", -1);
            await(() -> service.view(waiting).containsKey("workerCapacity"));
            synchronized (backend) {
                var state = backend.states.get(blocked);
                state.put("run_state", "ERROR");
                state.put("error_count", 9L);
                state.put("error_code", "SQLSERVER_CDC_RETENTION_GAP");
            }
            await(() -> "ERROR".equals(service.view(blocked).get("workerState"))
                    && "RUNNING".equals(service.view(waiting).get("workerState")));
            assertEquals(false, service.view(blocked).get("workerSlotOccupied"));
            var status = Model.JSON.valueToTree(service.view(blocked)).path("status");
            assertEquals("SQLSERVER_CDC_RETENTION_GAP", status.path("error_code").asText());
            assertEquals("uuid:1", status.path("capture_gtid").asText());
            assertEquals(1, workers.active.get());
            assertEquals(2, workers.starts.get());

            service.command(waiting, "STOP", revision(service, waiting), "stop_waiting", -1);
            await(() -> "STOPPED".equals(service.view(waiting).get("workerState")));
            assertEquals(0, workers.active.get());
            service.command(blocked, "RESUME", revision(service, blocked), "resume_blocked", 9);
            await(() -> "RUNNING".equals(service.view(blocked).get("workerState")));
            assertEquals(true, service.view(blocked).get("workerSlotOccupied"));
            assertEquals(1, backend.resumes.get());
        }
    }
    @Test void gaussDnRiskRequiresAdminAndTheCurrentFailureAndAppliesToOneWorker() throws Exception {
        String id = "gauss_remote";
        var backend = new Backend();
        var workers = new Workers();
        var permits = new java.util.concurrent.ConcurrentLinkedQueue<String>();
        var factory = new TaskWorker.Factory() {
            @Override public TaskWorker start(Path path,Path log,int heap) {
                return workers.start(path,log,heap);
            }
            @Override public TaskWorker start(Path path,Path log,int heap,TaskWorker.LaunchOptions options) {
                permits.add(options.capturePermit() == null ? "verified" : options.capturePermit().task());
                return start(path,log,heap);
            }
        };
        var config = config();
        config.users.add(user("operator",PlatformConfig.Role.OPERATOR,"operator-platform-test-token-too"));
        var flow = gaussCnTask(id);
        backend.initialize(id);
        synchronized(backend) {
            var state=backend.states.get(id);
            state.put("run_state","ERROR");
            state.put("error_count",5L);
            state.put("error_code",GaussDbCnSlots.DN_CHECK_DENIED);
        }
        try (var service=new TaskService(config,backend,factory)) {
            var admin=service.authenticate("Bearer "+TOKEN);
            var operator=service.authenticate("Bearer operator-platform-test-token-too");
            assertNotNull(admin);
            assertNotNull(operator);
            service.create(Model.JSON.writeValueAsString(flow),"create_gauss_scope");
            await(() -> service.view(id).containsKey("gaussDnRiskScope"));
            var plane = new LocalTaskPlane(service);
            var input=TaskRequest.of(TaskRequest.Kind.ACTION,id);
            input.action="ACCEPT_GAUSS_DN_RISK";
            input.revision=revision(service,id);
            input.requestId="confirm_gauss_risk";
            input.errorCount=5;
            assertThrows(IllegalArgumentException.class,()->plane.invoke(input,admin));
            input.reference=id;
            assertThrows(SecurityException.class,()->plane.invoke(input,operator));
            input.errorCount=4;
            assertThrows(TaskService.Conflict.class,()->plane.invoke(input,admin));
            input.errorCount=5;
            plane.invoke(input,admin);
            await(() -> permits.contains(id) && service.view(id).containsKey("gaussDnRiskAcceptedAt"));
            assertEquals(1,backend.resumes.get());
            assertTrue(operations(service,id).contains("GAUSSDB_CDC_CN_DN_RISK_ACCEPTED"));
        }
        try (var service=new TaskService(config,backend,factory)) {
            await(() -> permits.size()==2);
            assertEquals(List.of(id,id),List.copyOf(permits));
            service.command(id,"STOP",revision(service,id),"stop_gauss_scope",-1);
            await(() -> workers.active.get()==0);
            assertFalse(service.view(id).containsKey("gaussDnRiskAcceptedAt"));
        }
    }

    private static PipelineConfig gaussCnTask(String id) {
        var flow = task(id);
        flow.source = new Config.Source();
        flow.source.type = "GAUSSDB";
        flow.source.topology = "SINGLE";
        flow.source.clusterId = "test-cluster";
        flow.source.expectedVersion = "505.2.1.SPC0800";
        flow.source.database = "test_db";
        flow.source.username = "test_reader";
        flow.source.initializeStructuredSourceOptions("postgresql");
        flow.source.structuredSourceOptions("postgresql").put("url", "jdbc:postgresql://cn:8000/test_db");
        flow.source.setLegacyNativeOptions(GaussDbCaptureOptions.PROPERTY, new GaussDbCaptureOptions());
        flow.source.legacyNativeOptions(GaussDbCaptureOptions.PROPERTY, GaussDbCaptureOptions.class).profile = "DISTRIBUTED_CN_CSN_EXPERIMENTAL";
        flow.source.legacyNativeOptions(GaussDbCaptureOptions.PROPERTY, GaussDbCaptureOptions.class).slot = "rm_gauss";
        flow.source.legacyNativeOptions(GaussDbCaptureOptions.PROPERTY, GaussDbCaptureOptions.class).startCsn = "101";
        flow.databases.clear();
        flow.databases.add("app");
        flow.sourceTables.put("app",List.of("orders"));
        flow.targets.getFirst().mappings.clear();
        flow.targets.getFirst().mappings.put("app","replica");
        flow.targets.getFirst().uniquePolicy=JdbcSink.UniquePolicy.DOWNGRADE_BUSINESS;
        return flow;
    }

    @Test void changesGaussSqlCaptureTimeoutsWithoutChangingTheCheckpointIdentity() throws Exception {
        var flow = gaussCnTask("gauss-timeout");
        var capture = flow.source.legacyNativeOptions(GaussDbCaptureOptions.PROPERTY, GaussDbCaptureOptions.class);
        capture.profile = "CENTRALIZED_B_SQL_LSN_EXPERIMENTAL";
        capture.startCsn = null;
        capture.startLsn = "1/23";
        flow.validate();
        String fingerprint = flow.fingerprint();
        capture.captureQueryTimeoutSeconds = 60;
        capture.captureSocketTimeoutSeconds = 90;
        flow.validate();
        assertEquals(fingerprint, flow.fingerprint());
        capture.captureSocketTimeoutSeconds = 60;
        assertEquals("GAUSSDB_CDC_CAPTURE_TIMEOUT_INVALID",
                assertThrows(IllegalArgumentException.class, flow::validate).getMessage());
        var cn = gaussCnTask("gauss-cn-timeout");
        cn.source.legacyNativeOptions(GaussDbCaptureOptions.PROPERTY, GaussDbCaptureOptions.class).captureQueryTimeoutSeconds = 20;
        assertEquals("GAUSSDB_CDC_CAPTURE_TIMEOUT_INVALID",
                assertThrows(IllegalArgumentException.class, cn::validate).getMessage());
    }

    @Test void controllerRoutesGaussCnGapApprovalThroughTheActionApiForBothSyncModes() throws Exception {
        var config = config();
        var backend = new Backend();
        var workers = new Workers();
        try (var service = new TaskService(config, backend, workers); var server = new ConsoleServer(config, service)) {
            server.start();
            String base = "http://127.0.0.1:" + server.port();
            var approval = Map.of("scope", "GAUSS_CN_CSN_RANGE", "planHash", "c".repeat(64),
                    "acceptDataLoss", true, "reason", "accept the reviewed interval");
            for (var mode : List.of(PipelineConfig.SyncMode.INCREMENTAL_ONLY, PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL)) {
                String id = mode == PipelineConfig.SyncMode.INCREMENTAL_ONLY ? "gap_incremental" : "gap_full";
                var flow = gaussCnTask(id);
                flow.journal = new PipelineConfig.Storage();
                flow.journal.path = Path.of(config.dataDirectory, "journals", id).toString();
                flow.source.legacyNativeOptions(GaussDbCaptureOptions.PROPERTY, GaussDbCaptureOptions.class).slot = "rm_" + id;
                var target = flow.targets.getFirst();
                target.mappings.put("app", id + "_replica");
                target.metadataSchema = id + "_meta";
                target.syncMode = mode;
                if (mode == PipelineConfig.SyncMode.INCREMENTAL_ONLY)
                    target.businessStructurePolicy = PipelineConfig.BusinessStructurePolicy.USE_EXISTING;
                var yaml = Model.JSON.writeValueAsString(flow);
                service.create(yaml, "create_" + id);
                var parsed = TaskDefinition.parse(yaml, Path.of(config.tasksDirectory), Path.of(config.dataDirectory)).pipeline;
                parsed.prepareLocalDirectory();
                try (var journal = new io.github.rivomesh.cdc.JdbcJournal(parsed.journalSettings())) {
                    journal.initialize(parsed.fingerprint(), "generation", parsed.subscribers());
                }
                var path = "/api/tasks/" + id + "/actions";
                var payload = Model.JSON.createObjectNode().put("action", "CAPTURE_EXCLUDE")
                        .put("expectedRevision", revision(service, id)).put("errorCount", 1);
                payload.set("captureExclusion", Model.JSON.valueToTree(Map.of("planHash", "a".repeat(64),
                        "archiveSha256", "b".repeat(64), "boundaryHash", "c".repeat(64),
                        "acceptDataLoss", true, "reason", "archive-based exclusion is MySQL only")));
                var wrongScope = http(base, path, TOKEN, payload.toString(), "mysql_" + id);
                assertEquals(409, wrongScope.status, wrongScope.text);
                assertEquals("MYSQL_BINLOG_CONTENT_REVIEW_UNAVAILABLE", Model.JSON.readTree(wrongScope.text).path("code").asText());

                payload.set("captureExclusion", Model.JSON.valueToTree(approval));
                var accepted = http(base, path, TOKEN, payload.toString(), "apply_" + id);
                assertEquals(202, accepted.status, accepted.text);
                // The GaussDB handler checks journal state before opening a source connection.
                await(() -> operations(service, id).contains("SOURCE_REVIEW_STALE"));
                assertEquals("STOPPED", service.view(id).get("desired"));

                payload.put("expectedRevision", revision(service, id));
                var keyless = payload.putObject("captureExclusion").put("scope", "GAUSS_KEYLESS_IDENTITY_RISK")
                        .put("planHash", "d".repeat(64)).put("reason", "accept the replica identity risk");
                var missingConsent = http(base, path, TOKEN, payload.toString(), "unconfirmed_keyless_" + id);
                assertEquals(400, missingConsent.status, missingConsent.text);
                keyless.put("acceptDataLoss", true);
                var reviewedRisk = http(base, path, TOKEN, payload.toString(), "apply_keyless_" + id);
                if (mode == PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL) {
                    assertEquals(202, reviewedRisk.status, reviewedRisk.text);
                    await(() -> operations(service, id).contains("GAUSSDB_CDC_KEYLESS_REVIEW_STALE"));
                } else {
                    assertEquals(409, reviewedRisk.status, reviewedRisk.text);
                    assertEquals("GAUSSDB_CDC_KEYLESS_REVIEW_STALE", Model.JSON.readTree(reviewedRisk.text).path("code").asText());
                }
                assertEquals("STOPPED", service.view(id).get("desired"));
            }

            service.create(Model.JSON.writeValueAsString(task("mysql_source")), "create_mysql_source");
            var payload = Model.JSON.createObjectNode().put("action", "CAPTURE_EXCLUDE")
                    .put("expectedRevision", revision(service, "mysql_source")).put("errorCount", 1);
            payload.set("captureExclusion", Model.JSON.valueToTree(approval));
            var wrongProduct = http(base, "/api/tasks/mysql_source/actions", TOKEN, payload.toString(), "gauss_mysql_source");
            assertEquals(409, wrongProduct.status, wrongProduct.text);
            assertEquals("GAUSSDB_CDC_CN_GAP_SKIP_UNAVAILABLE", Model.JSON.readTree(wrongProduct.text).path("code").asText());
            assertEquals(0, workers.starts.get());
        }
    }

    @Test void completedSnapshotKeepsItsRunIntentWithoutStartingAWorker() throws Exception {
        PlatformConfig c = config();
        Backend backend = new Backend();
        Workers workers = new Workers();
        PipelineConfig snapshot = task("snapshot");
        snapshot.targets.getFirst().syncMode = PipelineConfig.SyncMode.SNAPSHOT_ONLY;
        backend.initialize(snapshot.pipelineId);
        backend.states.get(snapshot.pipelineId).put("phase", "SNAPSHOT_DONE");
        try (TaskService service = new TaskService(c, backend, workers)) {
            service.create(Model.JSON.writeValueAsString(snapshot), "create_snapshot");
            service.command(snapshot.pipelineId, "START", revision(service, snapshot.pipelineId), "start_snapshot", -1);
            await(() -> "SNAPSHOT_DONE".equals(service.view(snapshot.pipelineId).get("workerState")));
            assertEquals("RUNNING", service.view(snapshot.pipelineId).get("desired"));
            assertEquals(false, service.view(snapshot.pipelineId).get("workerSlotOccupied"));
            assertEquals(0, workers.starts.get());
        }
    }
    @Test void fileEditsCannotChangeTheConfigurationOfAnAlreadyLoadedWorker()throws Exception{
        PlatformConfig c=config();c.autoStart=true;Backend backend=new Backend();Workers workers=new Workers();
        java.util.concurrent.atomic.AtomicReference<PipelineConfig> launched=new java.util.concurrent.atomic.AtomicReference<>();
        try(TaskService service=new TaskService(c,backend,(path,log,heap)->{launched.set(PipelineConfig.load(path));return workers.start(path,log,heap);})){
            service.create(Model.JSON.writeValueAsString(task("original")),"create_original");
            Thread.sleep(150);assertEquals(0,workers.starts.get(),"UI/API creation never inherits file autoStart");
            Files.write(Paths.get(c.tasksDirectory,"original.yml"),Model.JSON.writeValueAsBytes(task("edited")));
            service.command("original","START",revision(service,"original"),"start_original",-1);
            await(()->launched.get()!=null);
            assertEquals("original",launched.get().pipelineId);assertEquals("original",launched.get().targets.getFirst().mappings.get("original"));
        }
    }
    @Test void oneInvalidFileDoesNotPreventOtherIndependentConfigurations()throws Exception{
        PlatformConfig c=config();Files.createDirectories(Paths.get(c.tasksDirectory));
        Files.write(Paths.get(c.tasksDirectory,"valid.yml"),Model.JSON.writeValueAsBytes(task("valid")));
        Files.write(Paths.get(c.tasksDirectory,"invalid.yml"),"password: should-not-appear\nsource: [".getBytes(StandardCharsets.UTF_8));
        try(TaskService service=new TaskService(c,new Backend(),new Workers())){
            String view=Model.JSON.writeValueAsString(service.list());assertTrue(view.contains("valid"));assertTrue(view.contains("invalid.yml"));assertFalse(view.contains("should-not-appear"));
        }
    }
    @Test void analyticalEndpointClaimsUseTheProductDefaultPort() throws Exception {
        var plan = task("analytical-port");
        var target = plan.targets.getFirst();
        target.setProductId("GBASE_8A");
        target.url = "jdbc:gbase://db.example/warehouse";
        var create = TaskDefinition.class.getDeclaredConstructor(PipelineConfig.class, String.class);
        create.setAccessible(true);
        var definition = create.newInstance(plan, "");
        var omitted = definition.spaces(false);
        assertTrue(omitted.containsKey("gbase://db.example:5258/warehouse"));
        target.url = "jdbc:gbase://db.example:5258/warehouse";
        assertEquals(omitted, definition.spaces(false));
        target.url = "jdbc:gbase://db.example:5259/warehouse";
        assertNotEquals(omitted, definition.spaces(false));
    }

    @Test void h2EndpointClaimsNormalizeTheDefaultPortAndHostWithoutChangingTheDatabaseName() {
        var provider = io.github.rivomesh.cdc.JdbcTargets.require("H2_DATABASE").provider();
        String canonical = provider.destinationKey("jdbc:h2:tcp://Host.Example/Source");
        assertEquals("jdbc:h2:tcp://host.example:9092/Source", canonical);
        assertEquals(canonical, provider.destinationKey("jdbc:h2:tcp://host.example:9092/Source"));
        assertNotEquals(canonical, provider.destinationKey("jdbc:h2:tcp://host.example:9092/source"));
        assertEquals("H2_ENDPOINT_INVALID", assertThrows(IllegalArgumentException.class,
                () -> provider.validateEndpoint("jdbc:h2:tcp://bad host/source")).getMessage());
    }

    @Test void retiredWorkspaceAdviceOnlyKeepsTheWorkerCredentialBoundary()throws Exception {
        var config = Model.JSON.readValue("""
                {"workspaceAdvice":{"endpoint":"retired","apiKeyEnvironment":"RM_LEGACY_MODEL_TOKEN"}}
                """, PlatformConfig.class);
        assertTrue(config.protectedEnvironment.contains("RM_LEGACY_MODEL_TOKEN"));
        assertFalse(Model.JSON.valueToTree(config).has("workspaceAdvice"));
    }

    @Test void capabilitiesDescribeRecoveryOnlyForTheActualTargetProfiles()throws Exception{
        PlatformConfig config=config();
        try(TaskService service=new TaskService(config,new Backend(),new Workers());ConsoleServer server=new ConsoleServer(config,service)){
            server.start();String base="http://127.0.0.1:"+server.port();
            Response response=http(base,"/api/capabilities",TOKEN,null,null);
            assertEquals(200,response.status);
            JsonNode catalog=Model.JSON.readTree(response.text);
            Set<String> supported=new TreeSet<>();
            Set<String> verifiedMultiContainerSinks=new TreeSet<>();
            Set<String> verifiedSqlServerRoles=new TreeSet<>();
            for(JsonNode row:catalog){
                String product=row.path("id").asText();
                String role=row.path("role").asText();
                String scope=row.path("verificationScope").asText();
                if("SQLSERVER".equals(product)){
                    assertEquals("VERIFIED",row.path("status").asText(),role);
                    assertEquals("LOCAL_DOCKER_AMD64",scope,role);
                    verifiedSqlServerRoles.add(role);
                }
                if(!"SINK".equals(role)){
                    assertFalse(row.has("transactionSkip"));assertFalse(row.has("rebuildMode"));
                    continue;
                }
                boolean reviewedSql=Set.of("MYSQL","POSTGRESQL").contains(product);
                assertEquals(reviewedSql?"REVIEWED_LOCAL_TRANSACTION":"UNAVAILABLE",row.path("transactionSkip").asText(),product);
                assertEquals(reviewedSql?"REVIEWED_BEFORE_IMAGES":"UNAVAILABLE",row.path("transactionCompensation").asText(),product);
                assertEquals("PLANNED".equals(row.path("status").asText())?"UNAVAILABLE":"MANUAL_NEW_BASELINE",row.path("rebuildMode").asText(),product);
                if(reviewedSql)supported.add(product);
                if("LOCAL_MULTI_CONTAINER".equals(scope)){
                    boolean partial = AnalyticalCapabilityCatalog.rows(product).stream().anyMatch(profile ->
                            role.equals(profile.get("role")) && "PARTIALLY_VERIFIED".equals(profile.get("status")));
                    if(partial){
                        assertEquals("PARTIALLY_VERIFIED",row.path("status").asText(),product);
                    }else{
                        assertEquals("VERIFIED",row.path("status").asText(),product);
                        verifiedMultiContainerSinks.add(product);
                    }
                }
            }
            assertEquals(Set.of("SOURCE","SINK"),verifiedSqlServerRoles);
            assertEquals(Set.of("MYSQL","POSTGRESQL"),supported);
            var expectedVerified = new java.util.HashSet<>(Set.of("MARIADB","OCEANBASE","PERCONA_SERVER","TIDB"));
            expectedVerified.addAll(MessageConnectionFixtures.verifiedProducts());
            for (var profile : io.github.rivomesh.cdc.AnalyticalConnectionV1.profiles())
                if (profile.transport() == io.github.rivomesh.cdc.AnalyticalConnectionV1.Transport.PG_MPP)
                    expectedVerified.add(profile.product());
            for (String product : io.github.rivomesh.cdc.MessageConnectorV1.providerCatalogProducts()) {
                var connector = io.github.rivomesh.cdc.MessageConnectors.find(product);
                var evidence = connector == null ? null : connector.provider().catalogEvidence();
                if (evidence != null && evidence.status() == io.github.rivomesh.api.ConnectorCapability.Status.VERIFIED)
                    expectedVerified.add(product);
            }
            for (String product : io.github.rivomesh.cdc.CatalogSnapshots.catalogProducts()) {
                var connector = io.github.rivomesh.cdc.CatalogSnapshots.find(product);
                var evidence = connector == null ? null : connector.catalogEvidence(io.github.rivomesh.api.ConnectorCapability.Role.SINK);
                if (evidence != null && evidence.status() == io.github.rivomesh.api.ConnectorCapability.Status.VERIFIED)
                    expectedVerified.add(product);
            }
            for (String product : io.github.rivomesh.cdc.StatefulTargets.entries()) {
                var workspace = io.github.rivomesh.cdc.DataWorkspaces.require(product);
                var evidence = workspace.catalogEvidence(io.github.rivomesh.api.ConnectorCapability.Role.SINK);
                if (evidence != null && evidence.status() == io.github.rivomesh.api.ConnectorCapability.Status.VERIFIED)
                    expectedVerified.add(product);
            }
            assertEquals(expectedVerified, verifiedMultiContainerSinks);
        }
    }
    @Test void httpRolesProtectEveryMutationBeforeItReachesTheTaskService()throws Exception{
        PlatformConfig c=config();c.authToken=null;String admin="administrator-token-private-at-least-24",viewer="read-only-token-private-at-least-24",operator="operations-token-private-at-least-24";c.users=Arrays.asList(user("admin",PlatformConfig.Role.ADMIN,admin),user("reader",PlatformConfig.Role.VIEWER,viewer),user("operator",PlatformConfig.Role.OPERATOR,operator));Backend backend=new Backend();Workers workers=new Workers();
        try(TaskService service=new TaskService(c,backend,workers);ConsoleServer server=new ConsoleServer(c,service)){
            server.start();String base="http://127.0.0.1:"+server.port();String json="{\"config\":"+Model.JSON.writeValueAsString(task("roles"))+"}";
            assertEquals(401,http(base,"/api/session","invalid-token",null,null).status);Response created=http(base,"/api/tasks",admin,json,"roles_create");assertEquals(201,created.status);assertEquals("admin",Model.JSON.readTree(created.text).path("createdBy").asText());
            Response session=http(base,"/api/session",viewer,null,null);assertEquals(200,session.status);JsonNode view=Model.JSON.readTree(session.text);assertEquals("reader",view.path("id").asText());assertEquals("VIEWER",view.path("role").asText());assertEquals(1,view.path("permissions").size());for(String secret:Arrays.asList(admin,viewer,operator))assertFalse(session.text.contains(secret));
            assertEquals(200,http(base,"/api/tasks",viewer,null,null).status);assertEquals(403,http(base,"/api/tasks",viewer,"not-json","viewer_create").status);assertEquals(403,http(base,"/api/tasks",operator,json,"operator_create").status);
            String start="{\"action\":\"START\",\"actorId\":\"admin\",\"actorRole\":\"ADMIN\",\"expectedRevision\":\""+revision(service,"roles")+"\"}";
            assertEquals(403,http(base,"/api/tasks/roles/actions",viewer,start,"viewer_start").status);assertEquals(0,workers.starts.get());assertEquals(202,http(base,"/api/tasks/roles/actions",operator,start,"operator_start").status);await(()->workers.starts.get()==1);
            JsonNode operation=Model.JSON.valueToTree(service.view("roles")).path("operations").get(0);assertEquals("operator",operation.path("actorId").asText());assertEquals("OPERATOR",operation.path("actorRole").asText());
            assertEquals(202,http(base,"/api/tasks/roles/actions",operator,start,"operator_start").status);assertEquals(409,http(base,"/api/tasks/roles/actions",admin,start,"operator_start").status);assertEquals(1,workers.starts.get());
            assertEquals(403,http(base,"/api/tasks/roles/actions",operator,"{\"action\":\"RESET\"}","operator_unknown").status);assertEquals(1,((List<?>)service.list().get("tasks")).size());
        }
        try(TaskService reloaded=new TaskService(c,backend,workers)){JsonNode state=Model.JSON.valueToTree(reloaded.view("roles"));assertEquals("admin",state.path("createdBy").asText());assertEquals("operator",state.path("operations").get(0).path("actorId").asText());}
    }
    @Test void credentialConfigurationRejectsAmbiguityAndRequiresAnAdministrator()throws Exception{
        PlatformConfig c=config();c.users.add(user("viewer",PlatformConfig.Role.VIEWER,TOKEN));assertEquals("PLATFORM_USER_TOKEN_COLLISION",assertThrows(IllegalArgumentException.class,c::validateAccess).getMessage());
        c.users.clear();c.authToken=null;c.users.add(user("reader",PlatformConfig.Role.VIEWER,TOKEN));assertEquals("PLATFORM_ADMIN_REQUIRED",assertThrows(IllegalArgumentException.class,c::validateAccess).getMessage());c.users.get(0).role=PlatformConfig.Role.ADMIN;c.validateAccess();c.users.add(user("reader",PlatformConfig.Role.OPERATOR,"different-operations-token-at-least-24"));assertEquals("PLATFORM_USERS_INVALID",assertThrows(IllegalArgumentException.class,c::validateAccess).getMessage());
    }
    @Test void consoleServesLocalizedOperationsManualsAsHtml() throws Exception {
        var config = config();
        try (var service = new TaskService(config, new Backend(), new Workers());
             var server = new ConsoleServer(config, service);
             var client = HttpClient.newHttpClient()) {
            server.start();
            String base = "http://127.0.0.1:" + server.port();
            for (String locale : List.of("en", "zh-CN")) {
                String path = "/operations/" + locale + "/connector-roadmap";
                assertEquals(401, http(base, path, null, null, null).status);
                assertEquals(401, http(base, path + ".md", null, null, null).status);
                var request = HttpRequest.newBuilder(URI.create(base + path))
                        .header("Authorization", "Bearer " + TOKEN).GET().build();
                var page = client.send(request, HttpResponse.BodyHandlers.ofString());
                assertEquals(200, page.statusCode());
                assertEquals("text/html; charset=utf-8", page.headers().firstValue("Content-Type").orElseThrow());
                assertTrue(page.body().contains("<html lang=\"" + locale + "\">"));
                assertTrue(page.body().contains("<table>"));
                assertTrue(page.body().contains("href=\"/api/operations/" + locale + "/messaging#"));
                assertTrue(page.body().contains("href=\"/#operations\""));
                assertEquals(200, http(base, path + ".md", TOKEN, null, null).status);
                assertEquals(200, http(base, "/operations/" + locale + "/dm", TOKEN, null, null).status);
            }
            assertEquals(404, http(base, "/operations/en/not-a-guide", TOKEN, null, null).status);
        }
    }

    @Test void httpRequiresAuthPreservesSecretsAndServesTheActualUi()throws Exception{
        PlatformConfig c=config();Backend backend=new Backend();Workers workers=new Workers();
        try(TaskService service=new TaskService(c,backend,workers);ConsoleServer server=new ConsoleServer(c,service)){
            server.start();String base="http://127.0.0.1:"+server.port();
            assertEquals(200,http(base,"/healthz",null,null,null).status);
            assertEquals(401,http(base,"/api/tasks",null,null,null).status);
            assertEquals("ADMIN",Model.JSON.readTree(http(base,"/api/session",TOKEN,null,null).text).path("role").asText());
            Response console=http(base,"/",null,null,null);
            assertEquals(200,console.status);
            assertTrue(console.text.contains("<title>RivoMesh</title>"));
            assertTrue(console.text.contains("/brand/wordmark.svg"));
            assertTrue(http(base,"/app.js",null,null,null).text.contains("expectedRevision"));
            assertTrue(http(base,"/",null,null,null).text.contains("/recovery.js"));
            Response recovery=http(base,"/recovery.js",null,null,null);assertEquals(200,recovery.status);assertTrue(recovery.text.contains("RivomeshRecovery"));
            String json="{\"config\":"+Model.JSON.writeValueAsString(task("web"))+"}";
            Response created=http(base,"/api/tasks",TOKEN,json,"web_create");assertEquals(201,created.status);assertFalse(created.text.contains("secret"));
            assertEquals(201,http(base,"/api/tasks",TOKEN,json,"web_create").status);
            assertEquals(400,http(base,"/api/tasks",TOKEN,"{\"yaml\":\"password: hidden-secret\\nsource: [\"}","bad_create").status);
            Response list=http(base,"/api/tasks",TOKEN,null,null);assertEquals(1,Model.JSON.readTree(list.text).get("tasks").size());
            // HttpURLConnection silently removes Origin, so send the wire request directly.
            try(Socket socket=new Socket("127.0.0.1",server.port())){
                socket.setSoTimeout(3000);socket.getOutputStream().write(("GET /api/tasks HTTP/1.1\r\nHost: 127.0.0.1:"+server.port()+"\r\nAuthorization: Bearer "+TOKEN+"\r\nOrigin: https://untrusted.example\r\nConnection: close\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
                assertTrue(new BufferedReader(new InputStreamReader(socket.getInputStream(),StandardCharsets.US_ASCII)).readLine().contains("403"));
            }
            assertEquals(404,http(base,"/../pom.xml",null,null,null).status);
        }
    }
    static PipelineConfig pipeline(String id){
        PipelineConfig p=new PipelineConfig();p.pipelineId=id;p.source.username="reader";p.source.password="source-secret";p.source.serverId=910099;p.databases=Arrays.asList("orders","inventory");
        PipelineConfig.Target t=new PipelineConfig.Target();t.id="pg";t.product=TargetProduct.PROVIDED_JDBC;t.url="jdbc:postgresql://target/db";t.username="writer";t.password="target-secret";t.mappings.put("orders",id+"_orders");t.mappings.put("inventory",id+"_inventory");p.targets.add(t);return p;
    }
    @Test void importsKeepOneManagedJournalAcrossWorkerSnapshotsAndControllerRestart()throws Exception{
        PlatformConfig c=config();Workers workers=new Workers();PipelineConfig p=pipeline("fanout");p.source.password="${PATH}";
        com.fasterxml.jackson.databind.node.ObjectNode tree=Model.JSON.valueToTree(p);((com.fasterxml.jackson.databind.node.ObjectNode)tree.get("journal")).remove("path");String yaml=tree.toString();
        try(TaskService service=new TaskService(c,new Backend(),workers)){
            Map<String,Object> view=service.create(yaml,"create_fanout");assertEquals(PipelineConfig.FORMAT_VERSION,view.get("formatVersion"));assertEquals("orders, inventory",view.get("sourceDatabase"));
            service.command("fanout","START",revision(service,"fanout"),"start_fanout",-1);await(()->workers.starts.get()==1);
            Path file=directory.resolve("data/worker-configs/fanout.yml");PipelineConfig actual=PipelineConfig.load(file);assertEquals(directory.resolve("data/journals/fanout"),actual.localDirectory());
            assertTrue(new String(Files.readAllBytes(file),StandardCharsets.UTF_8).contains("${PATH}"),"Do not expand a credential reference twice through a worker snapshot");assertFalse(Model.JSON.writeValueAsString(service.view("fanout")).contains("target-secret"));
        }
        try(TaskService service=new TaskService(c,new Backend(),workers)){await(()->workers.starts.get()==2);assertEquals(PipelineConfig.FORMAT_VERSION,service.view("fanout").get("formatVersion"));assertTrue(((List<?>)service.list().get("invalidConfigs")).isEmpty());}
    }
    @Test void preparingSourceSnapshotsDoesNotDeclareUninitializedTargetsStreaming()throws Exception{
        PipelineConfig p=pipeline("snapshot-status");p.journal.path=directory.resolve("status-journal").toString();p.prepareLocalDirectory();try(io.github.rivomesh.cdc.JdbcJournal journal=new io.github.rivomesh.cdc.JdbcJournal(p.journalSettings())){
            journal.initialize(p.fingerprint(),"generation",p.subscribers());io.github.rivomesh.cdc.Journal.Lease lease=journal.claim("owner",30000);io.github.rivomesh.cdc.TableSchema table=new io.github.rivomesh.cdc.TableSchema();table.id="status-table";table.database="orders";table.name="items";io.github.rivomesh.cdc.TableSchema.Column column=new io.github.rivomesh.cdc.TableSchema.Column();column.name="value";column.type=io.github.rivomesh.cdc.TableSchema.Type.STRING;table.columns.add(column);journal.saveSchema(lease,table);io.github.rivomesh.api.SourcePosition baseline=new io.github.rivomesh.api.SourcePosition(1,"MYSQL",p.source.clusterId,Collections.singletonMap("gtidSet",""));io.github.rivomesh.cdc.Journal.SnapshotState snapshot=journal.beginSnapshot(lease,"source",table,baseline);journal.finishSnapshot(lease,snapshot);
            assertEquals("TARGET_SNAPSHOT",PipelineBackend.status(p).get("phase"));journal.acknowledgeSnapshot(lease,"pg",snapshot);assertEquals("STREAMING",PipelineBackend.status(p).get("phase"));
        }
    }
    @Test void localJournalImportsCannotSelectOtherPathsAndTargetMappingsCannotOverlap()throws Exception{
        PlatformConfig c=config();try(TaskService service=new TaskService(c,new Backend(),new Workers())){
            PipelineConfig p=pipeline("unsafe");p.journal.path="../../other-application";
            String unsafe=Model.JSON.writeValueAsString(p);assertEquals("LOCAL_JOURNAL_MIGRATION_REQUIRED",assertThrows(TaskService.Conflict.class,()->service.create(unsafe,"create_unsafe")).getMessage());
            PipelineConfig old=task("old");old.source.host="different-source";old.targets.getFirst().url="jdbc:postgresql://target/db";old.targets.getFirst().mappings.put(old.pipelineId,"overlap_orders");service.create(Model.JSON.writeValueAsString(old),"create_first_mapping");
            p=pipeline("overlap");p.journal.mode="EXTERNAL";p.journal.url="jdbc:postgresql://journal/db";p.journal.username="journal";String value=Model.JSON.writeValueAsString(p);
            assertEquals("DESTINATION_OVERLAP",assertThrows(TaskService.Conflict.class,()->service.create(value,"create_overlap")).getMessage());
        }
    }
    @Test void diagnosticBurstReturnsRetryAfterAndLeavesTaskStatusAvailable()throws Exception{
        PlatformConfig c=config();
        try(TaskService service=new TaskService(c,new Backend(),new Workers());
            ConsoleServer server=new ConsoleServer(c,service)){
            HttpClient client=HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
            service.create(Model.JSON.writeValueAsString(task("diagnostic_limit")),"create_diag_limit");
            server.start();
            String base="http://127.0.0.1:"+server.port();
            HttpRequest request=HttpRequest.newBuilder(URI.create(base+"/api/tasks/diagnostic_limit/diagnostics"))
                    .header("Authorization","Bearer "+TOKEN).timeout(Duration.ofSeconds(15)).GET().build();
            List<CompletableFuture<HttpResponse<String>>> reads=new ArrayList<>();
            for(int i=0;i<64;i++)reads.add(client.sendAsync(request,HttpResponse.BodyHandlers.ofString()));
            CompletableFuture.allOf(reads.toArray(CompletableFuture[]::new)).get(20,TimeUnit.SECONDS);
            List<HttpResponse<String>> results=reads.stream().map(CompletableFuture::join).toList();
            assertTrue(results.stream().anyMatch(response->response.statusCode()==200));
            HttpResponse<String> limited=results.stream().filter(response->response.statusCode()==429)
                    .findFirst().orElseThrow();
            assertEquals("1",limited.headers().firstValue("Retry-After").orElseThrow());
            assertEquals("DIAGNOSTICS_RATE_LIMITED",Model.JSON.readTree(limited.body()).path("code").asText());
            assertEquals(200,http(base,"/api/tasks/diagnostic_limit",TOKEN,null,null).status);
        }
    }

    static final class Response{int status;String text;Response(int status,String text){this.status=status;this.text=text;}}
    static Response http(String base,String path,String token,String body,String request)throws Exception{
        HttpURLConnection c=(HttpURLConnection)new URL(base+path).openConnection();c.setConnectTimeout(3000);c.setReadTimeout(5000);
        if(token!=null)c.setRequestProperty("Authorization","Bearer "+token);
        if(body!=null){c.setRequestMethod("POST");c.setDoOutput(true);c.setRequestProperty("Content-Type","application/json");c.setRequestProperty("X-Request-ID",request);try(OutputStream out=c.getOutputStream()){out.write(body.getBytes(StandardCharsets.UTF_8));}}
        int status=c.getResponseCode();try(InputStream in=status>=400?c.getErrorStream():c.getInputStream();ByteArrayOutputStream out=new ByteArrayOutputStream()){
            if(in!=null){byte[] b=new byte[4096];int n;while((n=in.read(b))!=-1)out.write(b,0,n);}return new Response(status,new String(out.toByteArray(),StandardCharsets.UTF_8));
        }finally{c.disconnect();}
    }
}
