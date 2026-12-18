package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import io.github.rivomesh.cdc.*;
import io.github.rivomesh.gaussdb.jdbc.Driver;
import java.nio.file.*;
import java.util.*;
import static io.github.rivomesh.platform.OidcBrowserLoginTest.*;
import static io.github.rivomesh.platform.AccountManagementTest.*;
import static org.junit.jupiter.api.Assertions.*;

public final class ClusterDdl {
    public static void main(String[] args) throws Exception {
        var fixture=new TenantPostgresRecoveryTest();
        fixture.directory=Path.of(args[0]);
        fixture.runPeerScenario((client,owner,a,b,c,h,url,password,to,stopMiddle)->{
            String root="/api/tenants/default/",id="orders_recovery",path=root+"tasks/"+id;
            var src=Map.of("id","source","name","source","product","GAUSSDB",
                    "endpoint","jdbc:postgresql://ct08.invalid:5432/sales_db","username","reader","credential","fixture-only",
                    "roles",Map.of("SOURCE",Map.of("database","sales_db")));
            var target=Map.of("id","target","name","target","product","POSTGRESQL",
                    "endpoint",url+"reporting","username","postgres","credential",password,
                    "roles",Map.of("SINK",Map.of("businessSchema","replica")));
            for (var connection:List.of(src,target)) {
                h.put("X-Request-ID","create_fixture_"+connection.get("id"));
                json(send(client,b+root+"connections","POST",h,Model.JSON.valueToTree(connection)),201);
            }
            var template=Model.JSON.readTree("""
                {"bindings":{"targets":{}},"config":{"formatVersion":1,"pipelineId":"orders_recovery",
                "source":{"type":"GAUSSDB","database":"sales_db","clusterId":"source","topology":"SINGLE",
                "expectedVersion":"505.2.1.SPC0800","gaussdbCdc":{"profile":"CENTRALIZED_B_SQL_LSN_EXPERIMENTAL",
                "slot":"orders_slot","startLsn":"0/10"}},"gaussDdlPolicy":"REVIEW",
                "databases":["sales"],"sourceTables":{"sales":["orders"]},
                "journal":{"mode":"LOCAL","namespace":"sync_log","maxBytes":1073741824},
                "targets":[{"id":"target-1","product":"POSTGRESQL","syncMode":"SNAPSHOT_AND_INCREMENTAL",
                "mappings":{"sales":"replica"}}]}}
                """);
            for (var item:json(send(client,c+root+"connections","GET",h,null),200).required("connections")) {
                String key=item.required("id").asText();
                template.withObject(key.equals("source")?"/bindings/source":"/bindings/targets/target-1")
                        .put("id",key).put("revision",item.required("revision").asText());
            }
            h.put("X-Request-ID","create_ddl_fixture");
            json(send(client,a+root+"tasks","POST",h,template),201);
            var config=owner.currentResourceDefinition(id).pipeline;
            long generation=Seed.pending(config);
            for (boolean changed:List.of(true,false)) {
                var task=json(send(client,b+path,"GET",h,null),200).at("/tasks/0");
                var input=Model.JSON.createObjectNode().put("expectedRevision",task.required("revision").asText())
                        .put("failureGeneration",generation);
                h.put("X-Request-ID",UUID.randomUUID().toString());
                h.put("Prefer","respond-async");
                var pending=send(client,b+path+"/gauss-ddl/review","POST",h,input);
                assertTrue(json(pending,202).required("reviewPending").asBoolean());
                var plan=new java.util.concurrent.atomic.AtomicReference<com.fasterxml.jackson.databind.JsonNode>();
                PlatformTest.await(()->{
                    var response=send(client,c+path+"/gauss-ddl/review","POST",h,input);
                    if (response.statusCode()==202) return false;
                    plan.set(json(response,200));
                    return true;
                });
                h.remove("Prefer");
                var review=plan.get();
                String digest=review.required("sha256").asText();
                assertEquals("0/30",review.at("/plan/checkpointAfter").asText());
                input.put("approvedSha256",digest);
                String request=changed?"changed_ddl_fixture":"approve_ddl_fixture";
                h.put("X-Request-ID",request);
                if (changed) Driver.field="changed_after_review";
                json(send(client,c+path+"/gauss-ddl/apply","POST",h,input),202);
                PlatformTest.await(()->{
                    var receipt=json(send(client,b+path+"/control-commands/"+request,"GET",h,null),200);
                    assertFalse(receipt.toString().contains(digest));
                    String phase=receipt.path("phase").asText();
                    if (!Set.of("SUCCEEDED","REJECTED","FAILED").contains(phase)) return false;
                    assertEquals(changed?"FAILED":"SUCCEEDED",phase,receipt.toString());
                    assertEquals(changed?"GAUSSDB_DDL_APPROVED_PLAN_CHANGED":"GAUSSDB_DDL_MIGRATION_APPLIED",
                            receipt.required("code").asText());
                    System.out.println("CT08 "+phase+" "+receipt.path("code").asText());
                    return true;
                });
                if (changed) {
                    Driver.field="tenant_no";
                    try (var rows=to.executeQuery("SELECT count(*) FROM information_schema.columns WHERE table_schema='replica' AND table_name='orders'")) {
                        assertTrue(rows.next());
                        assertEquals(1,rows.getInt(1));
                    }
                    try (var journal=new JdbcJournal(config.existingJournalSettings())) {
                        assertEquals("0/10",journal.captured().getPayload().get("lsn"));
                    }
                } else {
                    int reads=Driver.ddlReads.get();
                    json(send(client,b+path+"/gauss-ddl/apply","POST",h,input),202);
                    var receipt=json(send(client,c+path+"/control-commands/"+request,"GET",h,null),200);
                    assertEquals("SUCCEEDED",receipt.required("phase").asText());
                    assertEquals(reads,Driver.ddlReads.get());
                }
            }
            try(var rows=to.executeQuery("SELECT id,tenant_no FROM replica.orders")) {
                assertTrue(rows.next());
                assertEquals(17,rows.getLong(1));
                assertNull(rows.getString(2));
                assertFalse(rows.next());
            }
            try(var journal=new JdbcJournal(config.existingJournalSettings())){
                assertEquals("0/30",journal.captured().getPayload().get("lsn"));
                assertEquals("PAUSED",journal.status().get("run_state"));
            }
            assertTrue(Driver.ddlReads.get()>=3 && Driver.rowReads.get()>=3);
        });
        System.out.println("CT08_DDL_OK");
    }
}
