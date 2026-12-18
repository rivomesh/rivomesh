package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.GaussDbCnSlots;
import io.github.rivomesh.Model;
import io.github.rivomesh.cdc.JdbcJournal;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;

import java.net.http.HttpClient;
import java.nio.file.*;
import java.nio.file.attribute.PosixFilePermissions;
import java.sql.*;
import java.time.Duration;
import java.util.*;
import static io.github.rivomesh.platform.OidcBrowserLoginTest.*;
import static org.junit.jupiter.api.Assertions.*;

/** Disposable CT-08 database only. Never provision, drop, skip or reset a slot here. */
class GaussCnTenantAcceptanceTest {
    @TempDir Path directory;
    private static final String ROOT="/api/tenants/default/";
    private static final String TASK=ROOT+"tasks/orders_recovery";

    static void checkFixture(String database,String slot,String start) {
        if (!database.matches("ct08_[a-z0-9_]{1,48}") || !slot.matches("ct08_[a-z0-9_]{1,48}")
                || !start.matches("[1-9][0-9]{0,18}")) throw new IllegalArgumentException("Expected dedicated CT-08 fixture");
    }

    @Test void rejectBusinessIdentifiers() {
        checkFixture("ct08_db","ct08_slot","1234");
        assertThrows(IllegalArgumentException.class,()->checkFixture("orders","ct08_slot","1234"));
        assertThrows(IllegalArgumentException.class,()->checkFixture("ct08_db","rm_orders_cn11","1234"));
        assertThrows(IllegalArgumentException.class,()->checkFixture("ct08_db","ct08_slot","0"));
    }

    @Test @EnabledIfEnvironmentVariable(named="RIVOMESH_CT08_LIVE",matches="ALTER_DISPOSABLE_FIXTURE")
    void realCoordinator() throws Exception {
        Path file=Path.of(System.getenv("RIVOMESH_CT08_CONFIG"));
        assertTrue(Files.isRegularFile(file,LinkOption.NOFOLLOW_LINKS));
        assertEquals("rw-------",PosixFilePermissions.toString(Files.getPosixFilePermissions(file)));
        var settings=Model.JSON.readTree(Files.readAllBytes(file));
        String db=settings.required("database").asText(),slot=settings.required("slot").asText();
        String start=settings.required("startCsn").asText(), endpoint=settings.required("endpoint").asText();
        checkFixture(db,slot,start);
        assertTrue(endpoint.matches("jdbc:postgresql://[A-Za-z0-9.-]+:[0-9]+/"+db));
        var auth=new Properties();
        auth.setProperty("user",settings.required("username").asText());
        auth.setProperty("password",settings.required("password").asText());
        auth.setProperty("connectTimeout","10");
        auth.setProperty("socketTimeout","60");
        var driver=new io.github.rivomesh.gaussdb.jdbc.Driver();
        try(var connection=driver.connect(endpoint,auth);var source=connection.createStatement()){
            source.setQueryTimeout(30);
            try(var rows=source.executeQuery("SELECT current_database(),version()")){
                assertTrue(rows.next()&&db.equals(rows.getString(1))&&rows.getString(2).contains("505.2.1.SPC0800"));
            }
            assertEquals(start,position(source,slot));
            assertTrue(matches(source,"ct08",false));
            var fixture=new TenantPostgresRecoveryTest();
            fixture.directory=directory;
            fixture.runPeerScenario((client,owner,a,b,c,h,url,password,to,stopMiddle)->{
                for(var entry:List.of(Map.of("id","source","name","source","product","GAUSSDB","endpoint",endpoint,
                        "username",auth.getProperty("user"),"credential",auth.getProperty("password"),
                        "roles",Map.of("SOURCE",Map.of("database",db))),
                        Map.of("id","target","name","target","product","POSTGRESQL","endpoint",url+"reporting",
                        "username","postgres","credential",password,"roles",Map.of("SINK",Map.of("businessSchema","replica"))))){
                    h.put("X-Request-ID",UUID.randomUUID().toString());
                    assertEquals(201,send(client,b+ROOT+"connections","POST",h,Model.JSON.valueToTree(entry)).statusCode());
                }
                var template=Model.JSON.readTree("""
                    {"bindings":{"targets":{}},"config":{"formatVersion":1,"pipelineId":"orders_recovery",
                    "source":{"type":"GAUSSDB","clusterId":"source","topology":"SINGLE","expectedVersion":"505.2.1.SPC0800",
                    "gaussdbCdc":{"profile":"DISTRIBUTED_CN_CSN_EXPERIMENTAL"}},"gaussDdlPolicy":"REVIEW",
                    "databases":["ct08"],"sourceTables":{"ct08":["orders"]},
                    "journal":{"mode":"LOCAL","namespace":"sync_log","maxBytes":1073741824},
                    "targets":[{"id":"target-1","product":"POSTGRESQL","syncMode":"SNAPSHOT_AND_INCREMENTAL",
                    "mappings":{"ct08":"replica"}}]}}
                    """);
                template.withObject("/config/source").put("database",db);
                template.withObject("/config/source/gaussdbCdc").put("slot",slot).put("startCsn",start)
                        .put("replicationPort",settings.required("replicationPort").asInt());
                for(var pin:json(send(client,c+ROOT+"connections","GET",h,null),200).required("connections")){
                    String name=pin.required("id").asText();
                    template.withObject(name.equals("source")?"/bindings/source":"/bindings/targets/target-1")
                            .put("id",name).put("revision",pin.required("revision").asText());
                }
                h.put("X-Request-ID",UUID.randomUUID().toString());
                json(send(client,a+ROOT+"tasks","POST",h,template),201);
                command(client,b,c,h,"START");
                until("snapshot",()->matches(to,"replica",false));
                source.execute("ALTER TABLE ct08.orders ADD COLUMN tenant_no INTEGER");
                until("DDL interruption",()->task(client,c,h).path("errorCount").asLong()>0);
                var failed=task(client,c,h);
                var review=Model.JSON.createObjectNode().put("expectedRevision",failed.required("revision").asText())
                        .put("failureGeneration",failed.required("errorCount").asLong());
                h.put("X-Request-ID",UUID.randomUUID().toString());
                h.put("Prefer","respond-async");
                var plan=Model.JSON.createObjectNode();
                until("DDL review",()->{
                    var reply=send(client,b+TASK+"/gauss-ddl/review","POST",h,review);
                    if(reply.statusCode()==202)return false;
                    plan.set("result",json(reply,200)); return true;
                });
                h.remove("Prefer");
                String boundary=plan.at("/result/plan/checkpointAfter").asText();
                assertTrue(Long.compareUnsigned(Long.parseUnsignedLong(boundary),Long.parseUnsignedLong(start))>0);
                review.put("approvedSha256",plan.at("/result/sha256").asText());
                h.put("X-Request-ID",UUID.randomUUID().toString());
                for(String peer:List.of(c,b))json(send(client,peer+TASK+"/gauss-ddl/apply","POST",h,review),202);
                receipt(client,a,h);
                until("pause",()->"PAUSED".equals(task(client,c,h).path("status").path("run_state").asText()));
                stopMiddle.close();
                until("remaining majority",()->send(client,a+"/readyz","GET",Map.of(),null).statusCode()==200
                        &&send(client,c+"/readyz","GET",Map.of(),null).statusCode()==200);
                command(client,c,a,h,"RESUME");
                source.executeUpdate("INSERT INTO ct08.orders(id,tenant_no) VALUES (18,42)");
                until("resumed replication",()->matches(to,"replica",true));
                assertTrue(matches(source,"ct08",true));
                command(client,c,a,h,"STOP");
                until("worker shutdown",()->"STOPPED".equals(owner.view("orders_recovery").get("workerState")));
                var pipeline=owner.currentResourceDefinition("orders_recovery").pipeline;
                try(var journal=new JdbcJournal(pipeline.existingJournalSettings())){
                    String durable=journal.captured().getPayload().get("csn");
                    assertTrue(Long.compareUnsigned(Long.parseUnsignedLong(durable),Long.parseUnsignedLong(boundary))>0);
                    until("DN confirmation",()->durable.equals(position(source,slot)));
                }
            });
        }
    }

    private static String position(Statement source,String slot)throws SQLException{
        return GaussDbCnSlots.observeInitialCsns(source,List.of(slot)).get(slot).csn();
    }
    private static boolean matches(Statement sql,String schema,boolean after)throws SQLException{
        try(var r=sql.executeQuery("SELECT * FROM "+schema+".orders ORDER BY id")){
            if(r.getMetaData().getColumnCount()!=(after?2:1)||!r.next()||r.getLong("id")!=17)return false;
            if(after&&(r.getObject("tenant_no")!=null||!r.next()||r.getLong("id")!=18||r.getInt("tenant_no")!=42))return false;
            return !r.next();
        }catch(SQLException e){if("42P01".equals(e.getSQLState()))return false;throw e;}
    }
    private static JsonNode task(HttpClient client,String peer,Map<String,String> h)throws Exception{
        return json(send(client,peer+TASK,"GET",h,null),200).at("/tasks/0");
    }
    private static void command(HttpClient client,String peer,String observer,Map<String,String> h,String action)throws Exception{
        var state=task(client,observer,h);
        var body=Model.JSON.createObjectNode().put("action",action).put("expectedRevision",state.required("revision").asText());
        if("RESUME".equals(action))body.put("errorCount",state.required("errorCount").asLong());
        h.put("X-Request-ID",UUID.randomUUID().toString());
        json(send(client,peer+TASK+"/actions","POST",h,body),202);
        receipt(client,observer,h);
    }
    private static void receipt(HttpClient client,String peer,Map<String,String> h)throws Exception{
        until("command receipt",()->{
            var receipt=json(send(client,peer+TASK+"/control-commands/"+h.get("X-Request-ID"),"GET",h,null),200);
            var phase=receipt.path("phase").asText();
            assertFalse(Set.of("FAILED","REJECTED","CANCELLED").contains(phase),receipt.path("code").asText());
            return phase.equals("SUCCEEDED");
        });
    }
    private static void until(String label,PlatformTest.Condition ready)throws Exception{
        long deadline=System.nanoTime()+Duration.ofMinutes(15).toNanos();
        while(!ready.get()){
            if(System.nanoTime()>=deadline)fail("CT-08 timeout: "+label);
            Thread.sleep(500);
        }
    }
}
