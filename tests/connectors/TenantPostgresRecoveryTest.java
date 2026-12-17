package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.sql.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;

import static io.github.rivomesh.platform.AccountManagementTest.*;
import static io.github.rivomesh.platform.TenantDirectory.Login.TOKEN;
import static org.junit.jupiter.api.Assertions.*;

/** MT-38/57. A real pgoutput slot and the production worker, isolated by tests/tenant-postgres-recovery.sh. */
@EnabledIfEnvironmentVariable(named="RIVOMESH_TENANT_POSTGRES_TEST", matches="1")
class TenantPostgresRecoveryTest {
    private static final String ID = "orders_recovery";
    private static final String SLOT = "SELECT slot_name,confirmed_flush_lsn::text,active FROM pg_replication_slots WHERE plugin='pgoutput'";
    private static final String RECEIPT = "SELECT epoch,stream_seq,transaction_hash FROM sync_meta.rm_sink_job";
    @TempDir Path directory;
    private final String password = UUID.randomUUID().toString();

    private String docker(String... args) throws Exception {
        var command = new ArrayList<>(List.of("docker"));
        command.addAll(List.of(args));
        var builder = new ProcessBuilder(command).redirectError(ProcessBuilder.Redirect.INHERIT);
        builder.environment().put("POSTGRES_PASSWORD",password);
        var process = builder.start();
        if (!process.waitFor(60,TimeUnit.SECONDS)) {
            process.destroyForcibly();
            throw new IllegalStateException("Docker command timed out");
        }
        assertEquals(0,process.exitValue());
        return new String(process.getInputStream().readAllBytes(),StandardCharsets.UTF_8).trim();
    }

    @Test void offlineReplayPreservesSlotAndContinuesWithPendingWal() throws Exception {
        assertNull(System.getenv("DOCKER_HOST"),"Use a local Docker context");
        assertTrue(docker("context","inspect","--format","{{(index .Endpoints \"docker\").Host}}").startsWith("unix://"));
        String container = docker("run","--pull=never","--rm","-d","-e","POSTGRES_PASSWORD",
                "-p","127.0.0.1::5432","--tmpfs","/var/lib/postgresql/data","postgres:17.12",
                "-c","wal_level=logical");
        assertTrue(container.matches("[a-f0-9]{64}"));
        try {
            String address = docker("port",container,"5432/tcp");
            assertTrue(address.matches("127\\.0\\.0\\.1:[0-9]+"));
            String url = "jdbc:postgresql://"+address+"/";
            long end = System.nanoTime()+Duration.ofSeconds(30).toNanos();
            while (true) {
                try (var db = open(url+"postgres");
                     var sql = db.createStatement()) {
                    assertEquals("170012",row(sql,"SHOW server_version_num").getFirst());
                    sql.execute("CREATE DATABASE reporting");
                    break;
                } catch (SQLException startup) {
                    if (System.nanoTime() > end) throw startup;
                    Thread.sleep(250);
                }
            }
            try (var source = open(url+"postgres");
                 var target = open(url+"reporting");
                 var from = source.createStatement(); var to = target.createStatement()) {
                exercise(url,from,to);
            }
        } finally {
            docker("stop","--time","5",container);
        }
    }

    private Connection open(String url) throws SQLException {
        var pg = DriverManager.drivers().filter(driver -> driver.getClass().getName().equals("org.postgresql.Driver"))
                .findFirst().orElseThrow();
        var properties = new Properties();
        properties.setProperty("user","postgres");
        properties.setProperty("password",password);
        return pg.connect(url,properties);
    }

    private void exercise(String url,Statement from,Statement to) throws Exception {
        from.execute("CREATE SCHEMA sales");
        from.execute("CREATE TABLE sales.orders (id bigint PRIMARY KEY, amount integer NOT NULL)");
        from.execute("ALTER TABLE sales.orders REPLICA IDENTITY FULL");
        from.execute("CREATE PUBLICATION tenant_orders FOR TABLE sales.orders");
        from.execute("INSERT INTO sales.orders VALUES(1,10)");
        var fixture = new AccountManagementTest();
        fixture.directory = directory;
        var config = fixture.config();
        var root = Path.of(config.dataDirectory);
        Files.createDirectories(root.resolve("managed-files"));
        Map<String,Object> priorAudit;
        try (var tasks = new TaskService(config);
             var store = new ConnectionRegistry(root.resolve("connections"),null,null,()->{})) {
            activate(tasks);
            var source = store.save(null,Model.JSON.valueToTree(Map.of("id","source","name","Source",
                    "product","POSTGRESQL","endpoint",url+"postgres","username","postgres","credential",password,
                    "roles",Map.of("SOURCE",Map.of("database","postgres")))));
            var target = store.save(null,Model.JSON.valueToTree(Map.of("id","target","name","Target",
                    "product","POSTGRESQL","endpoint",url+"reporting","username","postgres","credential",password,
                    "roles",Map.of("SINK",Map.of("businessSchema","replica")))));
            var task = DelegatedTaskCreation.read(Model.JSON.valueToTree(Map.of("id",ID,
                    "source",Map.of("id","source","revision",source.get("revision")),
                    "target",Map.of("id","target","revision",target.get("revision")),
                    "sourceScope","sales","targetScope","replica","table","orders",
                    "syncMode","SNAPSHOT_AND_INCREMENTAL","sourcePublication","tenant_orders")));
            tasks.create(task.materialize(store,AccountGrants.ResourceScope.ALL),"create_native_task");
            var operator = user(tasks,"operator","OPERATOR",OP);
            operator.putArray("taskIds").add(ID);
            change(tasks,ROOT,"CREATE",null,operator,"create_native_operator");
            tasks.command(ID,"START",PlatformTest.revision(tasks,ID),"start_native_task",-1);
            await(tasks,()->row(to,"SELECT amount FROM replica.orders WHERE id=1").equals(List.of("10")));
            from.execute("UPDATE sales.orders SET amount=20 WHERE id=1");
            await(tasks,()->row(to,"SELECT amount FROM replica.orders WHERE id=1").equals(List.of("20")));
            tasks.command(ID,"STOP",PlatformTest.revision(tasks,ID),"stop_native_task",-1);
            await(tasks,()->row(from,SLOT).get(2).equals("f") && !PlatformTest.operations(tasks,ID).contains("PENDING"));
            priorAudit = tasks.auditPage(0,0,100);
            assertTrue(((Number)priorAudit.get("through")).longValue() > 0);
        }

        var slot = row(from,SLOT);
        var receipt = row(to,RECEIPT);
        assertTrue(Long.parseLong(receipt.get(1)) >= 1);
        var journal = root.resolve("journals").resolve(ID).resolve("rivomesh.mv.db");
        byte[] boundary = digest(journal);
        var before = TenantPreflight.read(root.resolve("controller.json"));
        from.execute("INSERT INTO sales.orders VALUES(2,30),(3,40)");
        for (boolean replay : List.of(false,true)) {
            var out = directory.resolve(replay ? "replay" : "candidate");
            var report = TenantMigration.rehearse(root,out,"legacy-admin",TOKEN);
            assertEquals(replay,report.get("replayed"));
            var candidate = out.resolve("controller.candidate");
            var next = TenantPreflight.read(candidate);
            assertEquals(Model.JSON.valueToTree(before.tasks),Model.JSON.valueToTree(next.tasks));
            Files.copy(candidate,root.resolve("controller.json"),StandardCopyOption.REPLACE_EXISTING);
            assertEquals(slot,row(from,SLOT));
            assertEquals(receipt,row(to,RECEIPT));
            assertArrayEquals(boundary,digest(journal));
            assertEquals(List.of("1"),row(to,"SELECT count(*) FROM replica.orders"));
        }

        try (var tasks = new TaskService(config);
             var store = new ConnectionRegistry(root.resolve("connections"),null,null,()->{})) {
            var actor = tasks.authenticate("Bearer "+OP);
            var session = new TenantDirectory.SessionScope("default",TOKEN,
                    tasks.tenantSession(actor,TOKEN,"default",null).get("revision").toString());
            long through = ((Number)priorAudit.get("through")).longValue();
            var retained = tasks.auditPage(0,through,100);
            for (String key : List.of("storeId","throughHash","anchorHash","events"))
                assertEquals(priorAudit.get(key),retained.get(key),key);
            var appended = tasks.auditPage(through,0,100);
            assertEquals(priorAudit.get("throughHash"),appended.get("previousHash"));
            assertEquals(1,Model.JSON.valueToTree(appended.get("events")).findValuesAsText("action").stream()
                    .filter("ACCOUNT_TENANT_MIGRATE"::equals).count());
            assertEquals(slot,row(from,SLOT));
            var start = TaskRequest.of(TaskRequest.Kind.ACTION,ID);
            start.requestId = "resume_native_task";
            start.action = "START";
            start.revision = PlatformTest.revision(tasks,ID);
            tasks.tenantTaskAction(actor,session,start,store);
            await(tasks,()->row(to,"SELECT count(*),sum(amount) FROM replica.orders").equals(List.of("3","90")));
            try (var check = from.getConnection().prepareStatement(
                    "SELECT confirmed_flush_lsn > ?::pg_lsn FROM pg_replication_slots WHERE slot_name=?")) {
                check.setString(1,slot.get(1));
                check.setString(2,slot.getFirst());
                await(tasks,()->{
                    try (var positions = check.executeQuery()) {
                        return positions.next() && positions.getBoolean(1);
                    }
                });
            }
            assertEquals(Long.parseLong(receipt.get(1))+1,Long.parseLong(row(to,RECEIPT).get(1)));
        }
    }

    private static byte[] digest(Path file) throws Exception {
        return MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(file));
    }

    private static void await(TaskService tasks,PlatformTest.Condition ready) throws Exception {
        long end = System.nanoTime()+Duration.ofSeconds(45).toNanos();
        while (System.nanoTime() < end) {
            try {
                if (ready.get()) return;
            } catch (SQLException starting) {
                if (!"42P01".equals(starting.getSQLState())) throw starting;
            }
            var view = tasks.view(ID);
            if ("ERROR".equals(((Map<?,?>)view.get("status")).get("run_state"))) break;
            Thread.sleep(200);
        }
        var view = tasks.view(ID);
        fail("CDC deadline or failure, worker="+view.get("workerState")+", code="+((Map<?,?>)view.get("status")).get("error_code"));
    }

    private static List<String> row(Statement sql,String query) throws SQLException {
        try (var rows = sql.executeQuery(query)) {
            if (!rows.next()) return List.of();
            var values = new ArrayList<String>();
            for (int i=1; i<=rows.getMetaData().getColumnCount(); i++) values.add(rows.getString(i));
            assertFalse(rows.next());
            return values;
        }
    }
}
