package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.sql.*;
import java.net.http.HttpClient;
import static io.github.rivomesh.platform.OidcBrowserLoginTest.*;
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
    private static final String RECEIPT = "SELECT epoch,stream_seq,transaction_hash,generation FROM sync_meta.rm_sink_job";
    @TempDir Path directory;
    private final String password = UUID.randomUUID().toString();

    private String docker(String... args) throws Exception {
        var command = new ArrayList<>(List.of("docker"));
        command.addAll(List.of(args));
        var builder = new ProcessBuilder(command).redirectError(ProcessBuilder.Redirect.INHERIT);
        builder.environment().put("POSTGRES_PASSWORD",password);
        builder.environment().put("MYSQL_ROOT_PASSWORD",password);
        var process = builder.start();
        if (!process.waitFor(60,TimeUnit.SECONDS)) {
            process.destroyForcibly();
            throw new IllegalStateException("Docker command timed out");
        }
        assertEquals(0,process.exitValue());
        return new String(process.getInputStream().readAllBytes(),StandardCharsets.UTF_8).trim();
    }

    @Test void offlineReplayPreservesSlotAndContinuesWithPendingWal() throws Exception {
        runDatabase(this::exercise);
    }

    @Test void sharedTenantResumesOnOriginalPeer() throws Exception {
        runDatabase((url,from,to)->cluster(url,from,to,null,null));
    }

    @Test @EnabledIfEnvironmentVariable(named="RIVOMESH_TEST_REDIS_SERVER", matches=".+")
    void sharedTenantAppendsRedis() throws Exception {
        runDatabase((url,from,to)->mysqlCluster(url,to));
    }

    @FunctionalInterface
    private interface DatabaseScenario {
        void run(String url,Statement from,Statement to) throws Exception;
    }

    @FunctionalInterface
    interface PeerScenario {
        void run(HttpClient client,TaskService owner,String left,String middle,String right,
                 Map<String,String> headers,String url,String password,Statement target,AutoCloseable stopMiddle) throws Exception;
    }

    void runPeerScenario(PeerScenario scenario) throws Exception {
        runDatabase((url,from,to)->cluster(url,from,to,null,scenario));
    }

    private void runDatabase(DatabaseScenario scenario) throws Exception {
        assertNull(System.getenv("DOCKER_HOST"),"Use a local Docker context");
        assertTrue(docker("context","inspect","--format","{{(index .Endpoints \"docker\").Host}}").startsWith("unix://"));
        String container = docker("run","--pull=never","--rm","-d","-e","POSTGRES_PASSWORD",
                "-p","127.0.0.1::5432","--tmpfs","/var/lib/postgresql/data",System.getProperty("test.postgres.image","postgres:17.12"),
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
                scenario.run(url,from,to);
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

    private void mysqlCluster(String url,Statement to) throws Exception {
        String container=docker("run","--pull=never","--rm","-d","-e","MYSQL_ROOT_PASSWORD",
                "-e","MYSQL_ROOT_HOST=%","-e","MYSQL_DATABASE=sales","-p","127.0.0.1::3306",
                "--tmpfs","/var/lib/mysql","mysql:8.4","--server-id=123","--gtid-mode=ON",
                "--enforce-gtid-consistency=ON","--binlog-row-image=FULL");
        try {
            String endpoint="jdbc:mysql://"+docker("port",container,"3306/tcp")+"/sales";
            long end=System.nanoTime()+Duration.ofSeconds(60).toNanos();
            Connection db;
            while (true) {
                try { db=DriverManager.getConnection(endpoint,"root",password); break; }
                catch (SQLException e) {
                    if (System.nanoTime()>end) throw e;
                    Thread.sleep(500);
                }
            }
            try (var source=db; var from=db.createStatement()) {
                from.execute("CREATE TABLE sales.orders(id int primary key, amount int not null)");
                from.execute("INSERT INTO sales.orders VALUES(1,10)");
                cluster(url,from,to,endpoint,null);
            }
        } finally {
            docker("stop","--time","5",container);
        }
    }

    private void cluster(String url,Statement from,Statement to,String mysql,PeerScenario scenario) throws Exception {
        if (mysql==null && scenario==null) prepare(from);
        var fixture = new OidcBrowserLoginTest();
        fixture.directory = directory;
        Map<String,Integer> peers;
        try (var x=new java.net.ServerSocket(0);var y=new java.net.ServerSocket(0);var z=new java.net.ServerSocket(0)) {
            peers=Map.of("a",x.getLocalPort(),"b",y.getLocalPort(),"c",z.getLocalPort());
        }
        var a=fixture.ratis("a",peers);
        var b=fixture.ratis("b",peers);
        var c=fixture.ratis("c",peers);
        String chrome=System.getenv("RIVOMESH_CHROME");
        if (chrome!=null) {
            try (var proxy=new java.net.ServerSocket(0)) {
                for (var node:List.of(a,b,c)) {
                    node.sessions.publicOrigin="http://127.0.0.1:"+proxy.getLocalPort();
                    node.sessions.secureCookie=false;
                    node.sessions.allowInsecureHttp=true;
                    node.sessions.rememberBrowser=false;
                }
            }
        }
        String origin=a.sessions.publicOrigin;
        for (var node:List.of(a,b,c)) {
            node.cluster.ratis.bootstrapTenant=true;
            node.cluster.tenantNodes=Map.of("a",List.of("default"),"b",List.of("default"),"c",List.of("default"));
            node.pollMillis=300;
        }
        try (var client=HttpClient.newHttpClient();
             var first=new TaskService(a);var second=new TaskService(b);var third=new TaskService(c);
             var sa=new ConsoleServer(a,first);var sb=new ConsoleServer(b,second);var sc=new ConsoleServer(c,third)) {
            sa.start();sb.start();sc.start();
            String left="http://127.0.0.1:"+sa.port(),middle="http://127.0.0.1:"+sb.port(),right="http://127.0.0.1:"+sc.port();
            for (var entry:List.of(left,middle,right))
                PlatformTest.await(()->send(client,entry+"/readyz","GET",Map.of(),null).statusCode()==200);
            var credentials=Model.JSON.createObjectNode().put("id","initial-admin").put("password",UUID.randomUUID().toString());
            json(send(client,left+"/api/setup","POST",Map.of("Origin",origin),credentials.deepCopy().put("code","S".repeat(43))),201);
            var login=send(client,middle+"/api/session/password","POST",Map.of("Origin",origin),credentials);
            json(login,200);
            var headers=new HashMap<>(Map.of("Cookie",cookie(login,ConsoleAddress.cookieName("session",a.sessions.secureCookie,"")),"X-Rivomesh-Tenant","default"));
            var identity=json(send(client,right+"/api/session","GET",headers,null),200);
            headers.put("Origin",origin);
            headers.put("X-CSRF-Token",identity.required("csrfToken").asText());
            headers.put("X-Authorization-Revision",identity.at("/tenantChoices/0/revision").asText());
            if (scenario!=null) {
                scenario.run(client,first,left,middle,right,headers,url,password,to,()->{ sb.close(); second.close(); });
                return;
            }
            String root="/api/tenants/default/";
            for (String id:List.of("source","target")) {
                boolean source=id.equals("source");
                var connection=Model.JSON.valueToTree(Map.of("id",id,"name",id,"product","POSTGRESQL",
                    "endpoint",url+(source?"postgres":"reporting"),"username","postgres","credential",password,
                    "roles",source?Map.of("SOURCE",Map.of("database","postgres")):Map.of("SINK",Map.of("businessSchema","replica"))));
                if (mysql!=null && source) connection=Model.JSON.valueToTree(Map.of("id",id,"name",id,"product","MYSQL",
                        "endpoint",mysql,"username","root","credential",password,"roles",Map.of("SOURCE",Map.of("database","sales"))));
                headers.put("X-Request-ID","create_real_"+id);
                json(send(client,middle+root+"connections","POST",headers,connection),201);
            }
            var pins=Model.JSON.createObjectNode();
            for (var item:json(send(client,right+root+"connections","GET",headers,null),200).required("connections")) {
                var id=item.required("id").asText();
                pins.putObject(id).put("id",id).put("revision",item.required("revision").asText());
            }
            headers.put("X-Request-ID","create_real_orders");
            var template=Model.JSON.createObjectNode();
            var bindings=template.putObject("bindings");
            bindings.set("source",pins.get("source"));
            bindings.set("journal",pins.get("target"));
            bindings.putObject("targets").set("target-1",pins.get("target"));
            var config=template.putObject("config").put("pipelineId",ID).put("formatVersion",1);
            if (mysql!=null) config.putObject("source").put("type","MYSQL").put("clusterId","source").put("serverId",4202635627L);
            else config.putObject("source").put("type","POSTGRESQL").put("database","postgres")
                    .put("clusterId","source").put("topology","SINGLE").putObject("postgresql")
                    .put("publication","tenant_orders").put("slotPrefix","tenant_recovery").put("commonCutValidation",true);
            config.putArray("databases").add("sales");
            config.putObject("sourceTables").putArray("sales").add("orders");
            config.putObject("journal").put("mode","EXTERNAL").put("namespace","tenant_journal").put("product","POSTGRESQL");
            config.putArray("targets").addObject().put("id","target-1").put("product","POSTGRESQL")
                    .put("syncMode","SNAPSHOT_AND_INCREMENTAL").putObject("mappings").put("sales","replica");
            json(send(client,left+root+"tasks","POST",headers,template),201);
            String detail=root+"tasks/"+ID;
            List<String> prior=null;
            String slot=null;
            for (String action:List.of("START","STOP","START","STOP")) {
                var task=json(send(client,middle+detail,"GET",headers,null),200).at("/tasks/0");
                headers.put("X-Request-ID",UUID.randomUUID().toString());
                var control=Model.JSON.createObjectNode().put("action",action).put("expectedRevision",task.required("revision").asText());
                json(send(client,right+detail+"/actions","POST",headers,control),202);
                String receipt=middle+detail+"/control-commands/"+headers.get("X-Request-ID");
                await(first,()->"SUCCEEDED".equals(json(send(client,receipt,"GET",headers,null),200).path("phase").asText()));
                if ("START".equals(action)) {
                    await(first,()->row(to,"SELECT amount FROM replica.orders WHERE id=1").equals(row(from,"SELECT amount FROM sales.orders WHERE id=1")));
                } else {
                    if (mysql!=null) {
                        await(first,()->"STOPPED".equals(first.view(ID).get("workerState")));
                        appendRedis(client,middle,right,headers,detail,to);
                        return;
                    }
                    await(first,()->row(from,SLOT).get(2).equals("f"));
                    if (row(from,"SELECT amount FROM sales.orders WHERE id=1").equals(List.of("10"))) {
                        prior=row(to,RECEIPT);
                        slot=row(from,SLOT).getFirst();
                        from.execute("UPDATE sales.orders SET amount=20 WHERE id=1");
                        assertEquals(List.of("10"),row(to,"SELECT amount FROM replica.orders WHERE id=1"));
                    }
                }
            }
            assertEquals(List.of("20"),row(to,"SELECT amount FROM replica.orders WHERE id=1"));
            assertEquals(slot,row(from,SLOT).getFirst());
            var after=row(to,RECEIPT);
            assertEquals(prior.get(3),after.get(3));
            assertTrue(Long.parseLong(after.getFirst())>Long.parseLong(prior.getFirst()));
            assertEquals(Long.parseLong(prior.get(1))+1,Long.parseLong(after.get(1)));
            var stopped=json(send(client,middle+detail,"GET",headers,null),200).at("/tasks/0");
            headers.put("X-Request-ID","restart_ddl_test");
            json(send(client,right+detail+"/actions","POST",headers,Model.JSON.createObjectNode()
                    .put("action","START").put("expectedRevision",stopped.required("revision").asText())),202);
            await(first,()->"SUCCEEDED".equals(json(send(client,middle+detail+"/control-commands/restart_ddl_test","GET",headers,null),200).path("phase").asText()));
            from.execute("BEGIN; TRUNCATE ONLY sales.orders CONTINUE IDENTITY RESTRICT; INSERT INTO sales.orders VALUES(2,30); COMMIT");
            PlatformTest.Condition blocked=()->"POSTGRESQL_TRUNCATE_REQUIRES_PLAN".equals(
                    row(to,"SELECT coalesce(error_code,'') FROM tenant_journal.rm_job").getFirst());
            long deadline=System.nanoTime()+Duration.ofSeconds(90).toNanos();
            while(!blocked.get()) {
                if (System.nanoTime()>deadline) fail("Expected TRUNCATE review, state="+row(to,"SELECT run_state,coalesce(error_code,'') FROM tenant_journal.rm_job"));
                Thread.sleep(300);
            }
            assertEquals(after,row(to,RECEIPT));
            assertEquals(List.of("1","20"),row(to,"SELECT id,amount FROM replica.orders"));
            var pending=json(send(client,middle+detail,"GET",headers,null),200).at("/tasks/0");
            var review=Model.JSON.createObjectNode().put("expectedRevision",pending.required("revision").asText())
                    .put("failureGeneration",Long.parseLong(row(to,"SELECT error_generation FROM tenant_journal.rm_job").getFirst()));
            var plan=json(send(client,right+detail+"/postgres-truncate/review","POST",headers,review),200);
            review.put("approvedSha256",plan.required("sha256").asText());
            String approval=UUID.randomUUID().toString();
            headers.put("X-Request-ID",approval);
            json(send(client,middle+detail+"/postgres-truncate/approve","POST",headers,review),202);
            PlatformTest.await(()->{
                var receipt=json(send(client,right+detail+"/control-commands/"+approval,"GET",headers,null),200);
                assertFalse(List.of("FAILED","REJECTED").contains(receipt.path("phase").asText()),receipt.path("code").asText());
                return "SUCCEEDED".equals(receipt.path("phase").asText());
            });
            assertEquals(after,row(to,RECEIPT));
            long resumeGeneration=Long.parseLong(row(to,"SELECT error_generation FROM tenant_journal.rm_job").getFirst());
            assertTrue(resumeGeneration>review.required("failureGeneration").asLong());
            PlatformTest.await(()->json(send(client,middle+detail,"GET",headers,null),200)
                    .at("/tasks/0/errorCount").asLong(-1)==resumeGeneration);
            var paused=json(send(client,middle+detail,"GET",headers,null),200).at("/tasks/0");
            headers.put("X-Request-ID","resume_ddl_test");
            json(send(client,right+detail+"/actions","POST",headers,Model.JSON.createObjectNode()
                    .put("action","RESUME").put("expectedRevision",paused.required("revision").asText())
                    .put("errorCount",paused.required("errorCount").asLong())),202);
            await(first,()->"SUCCEEDED".equals(json(send(client,middle+detail+"/control-commands/resume_ddl_test",
                    "GET",headers,null),200).path("phase").asText()));
            await(first,()->row(to,"SELECT count(*),max(id),max(amount) FROM replica.orders").equals(List.of("1","2","30")));
            assertEquals(Long.parseLong(after.get(1))+1,Long.parseLong(row(to,RECEIPT).get(1)));
            var running=json(send(client,middle+detail,"GET",headers,null),200).at("/tasks/0");
            var check=Model.JSON.createObjectNode().put("action","VALIDATE")
                    .put("expectedRevision",running.required("revision").asText());
            check.putObject("validation").put("gateMillis",10000).put("sourceMillis",20000)
                    .put("targetMillis",20000).putArray("targets").add("target-1");
            headers.put("X-Request-ID","tenant_common_cut");
            json(send(client,middle+detail+"/actions","POST",headers,check),202);
            json(send(client,right+detail+"/actions","POST",headers,check),202);
            await(first,()->{
                var receipt=json(send(client,right+detail+"/control-commands/tenant_common_cut","GET",headers,null),200);
                assertFalse(List.of("FAILED","REJECTED").contains(receipt.path("phase").asText()),receipt.path("code").asText());
                return "SUCCEEDED".equals(receipt.path("phase").asText());
            });
            var reports=json(send(client,right+detail+"/validations","GET",headers,null),200).required("reports");
            assertEquals(1,reports.size());
            var report=json(send(client,middle+detail+"/validations/"+reports.get(0).required("id").asText(),"GET",headers,null),200);
            assertEquals("VALIDATION_MATCH",report.path("code").asText());
            running=json(send(client,middle+detail,"GET",headers,null),200).at("/tasks/0");
            assertEquals("PAUSED",running.path("desired").asText());
            headers.put("X-Request-ID","stop_ddl_test");
            json(send(client,right+detail+"/actions","POST",headers,Model.JSON.createObjectNode()
                    .put("action","STOP").put("expectedRevision",running.required("revision").asText())),202);
            await(first,()->row(from,SLOT).get(2).equals("f"));
            if (chrome!=null) {
                var browser=new ProcessBuilder("node",System.getenv("RIVOMESH_BROWSER_SCRIPT"),origin,
                        directory.resolve("profile").toString(),left,middle,right).redirectErrorStream(true);
                var admin=new HashMap<>(headers);
                admin.remove("X-Rivomesh-Tenant");
                admin.remove("X-Authorization-Revision");
                var grant=Model.JSON.createObjectNode().put("name","Default").put("status","ACTIVE").put("confirmed",true);
                grant.putArray("loginMethods").add("TOKEN").add("PASSWORD");
                var members=grant.putObject("members");
                members.putArray("initial-admin").add("TENANT_ADMIN");
                for (String id:List.of("manager","reader","empty")) {
                    String token=UUID.randomUUID().toString();
                    browser.environment().put("TEST_"+id,token);
                    var accounts=json(send(client,middle+"/api/accounts","GET",admin,null),200);
                    var user=Model.JSON.createObjectNode().put("id",id).put("role","MEMBER").put("enabled",true)
                            .put("token",token).put("expectedRevision",accounts.required("revision").asText());
                    admin.put("X-Request-ID","create_browser_"+id);
                    json(send(client,left+"/api/accounts","POST",admin,user),201);
                    members.putArray(id).add(id.equals("manager")?"TENANT_ADMIN":"TENANT_MEMBER");
                }
                grant.putObject("selectedGrants").putArray("reader").addObject().put("permission","TASK_READ")
                        .put("scope","SELECTED").putArray("resourceIds").add(ID);
                grant.put("expectedRevision",json(send(client,right+"/api/accounts","GET",admin,null),200).required("revision").asText());
                admin.put("X-Request-ID","grant_browser_roles");
                json(send(client,middle+"/api/platform/tenants/default","PUT",admin,grant),200);
                browser.environment().put("TEST_PASSWORD",credentials.required("password").asText());
                var process=browser.start();
                try {
                    Path stop=directory.resolve("profile.stop-b");
                    long until=System.nanoTime()+Duration.ofSeconds(90).toNanos();
                    while (!Files.exists(stop) && !process.waitFor(100,TimeUnit.MILLISECONDS))
                        if (System.nanoTime()>until) fail("Browser did not reach peer shutdown");
                    if (Files.exists(stop)) {
                        sb.close();
                        second.close();
                        PlatformTest.await(()->send(client,left+"/readyz","GET",Map.of(),null).statusCode()==200
                                && send(client,right+"/readyz","GET",Map.of(),null).statusCode()==200);
                        Files.createFile(directory.resolve("profile.ready-ac"));
                    }
                    assertTrue(process.waitFor(45,TimeUnit.SECONDS));
                    String output=new String(process.getInputStream().readAllBytes(),StandardCharsets.UTF_8);
                    assertEquals(0,process.exitValue(),output);
                    assertTrue(output.contains("PASS Chromium"),output);
                } finally {process.destroyForcibly();}
            }
        }
    }

    private void appendRedis(HttpClient client,String entry,String observer,Map<String,String> headers,
                             String detail,Statement to) throws Exception {
        int port;
        try (var socket=new java.net.ServerSocket(0)) { port=socket.getLocalPort(); }
        String secret=UUID.randomUUID().toString();
        var broker=new ProcessBuilder(System.getenv("RIVOMESH_TEST_REDIS_SERVER"),"-")
                .directory(directory.toFile()).redirectErrorStream(true)
                .redirectOutput(directory.resolve("redis.log").toFile()).start();
        try {
            try (var config=broker.getOutputStream()) {
                config.write(("bind 127.0.0.1\nport "+port+"\nrequirepass "+secret
                        +"\nappendonly yes\nappendfsync always\nsave \"\"\n").getBytes(StandardCharsets.UTF_8));
            }
            String endpoint="redis://127.0.0.1:"+port+"/0";
            String connections="/api/tenants/default/connections";
            headers.put("X-Request-ID","create_real_stream");
            var connection=Model.JSON.createObjectNode().put("id","events").put("name","events")
                    .put("product","REDIS_STREAMS").put("endpoint",endpoint).put("credential",secret);
            connection.putObject("roles").putObject("SINK");
            json(send(client,entry+connections,"POST",headers,connection),201);
            var created=json(send(client,observer+connections,"GET",headers,null),200).required("connections")
                    .findParents("id").stream().filter(item->"events".equals(item.path("id").asText())).findFirst().orElseThrow();
            String path=detail+"/configuration";
            var editor=json(send(client,observer+path+"/connections","GET",headers,null),200);
            var draft=(com.fasterxml.jackson.databind.node.ObjectNode)editor.required("config");
            var target=draft.withArray("targets").addObject().put("id","redis").put("product","REDIS_STREAMS")
                    .put("syncMode","INCREMENTAL_ONLY");
            target.putObject("messaging").put("stream","orders_events");
            target.putObject("mappings").put("sales","events");
            draft.withObject("/connectionBindings/targets").putObject("redis").put("id","events")
                    .put("role","SINK").set("revision",created.required("revision"));
            var input=Model.JSON.createObjectNode().put("expectedRevision",editor.required("revision").asText());
            input.set("config",draft);
            // The stopped worker's external journal lease can outlive the control receipt.
            long deadline=System.nanoTime()+Duration.ofSeconds(90).toNanos();
            com.fasterxml.jackson.databind.JsonNode review;
            while (true) {
                headers.put("X-Request-ID",UUID.randomUUID().toString());
                review=json(send(client,entry+path+"/validate","POST",headers,input),200).required("targetAdditionReview");
                if (!"TARGET_ADDITION_STOP_WORKER_REQUIRED".equals(review.path("code").asText())
                        || System.nanoTime()>deadline) break;
                Thread.sleep(1500);
            }
            assertEquals("READY",review.path("status").asText(),review.path("code").asText());
            var before=row(to,RECEIPT);
            input.put("confirmOffline",true).set("approval",review.required("clusterApproval"));
            headers.put("X-Request-ID","append_stream_target");
            json(send(client,observer+path+"/target-addition","POST",headers,input),202);
            PlatformTest.await(()->{
                var receipt=json(send(client,entry+detail+"/control-commands/append_stream_target","GET",headers,null),200);
                assertFalse(Set.of("REJECTED","FAILED").contains(receipt.path("phase").asText()),receipt.path("code").asText());
                return "SUCCEEDED".equals(receipt.path("phase").asText());
            });
            var committed=json(send(client,entry+path+"/connections","GET",headers,null),200);
            assertEquals("events",committed.at("/config/connectionBindings/targets/redis/id").asText());
            assertEquals(before,row(to,RECEIPT));
        } finally {
            broker.destroy();
            if(!broker.waitFor(5,TimeUnit.SECONDS))broker.destroyForcibly();
        }
    }

    private void prepare(Statement from) throws SQLException {
        from.execute("CREATE SCHEMA sales");
        from.execute("CREATE TABLE sales.orders (id bigint PRIMARY KEY, amount integer NOT NULL)");
        from.execute("ALTER TABLE sales.orders REPLICA IDENTITY FULL");
        from.execute("CREATE PUBLICATION tenant_orders FOR TABLE sales.orders");
        from.execute("INSERT INTO sales.orders VALUES(1,10)");
    }

    private void exercise(String url,Statement from,Statement to) throws Exception {
        prepare(from);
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
