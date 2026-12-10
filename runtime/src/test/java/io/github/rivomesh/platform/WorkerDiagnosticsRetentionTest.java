package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.cdc.Codec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class WorkerDiagnosticsRetentionTest {
    @TempDir Path logs;

    @Test void nodeTimelineUsesTheTaskEventIdentityAndEnforcesScopeAndPagination() throws Exception {
        Path allowed=logs.resolve("orders.log");
        Path denied=logs.resolve("restricted.log");
        WorkerDiagnostics.append(allowed,WorkerDiagnostics.Event.SNAPSHOT_STARTED,null);
        WorkerDiagnostics.append(denied,WorkerDiagnostics.Event.CAPTURE_READY,null);
        String table = "a".repeat(64);
        WorkerDiagnostics.observeSnapshot(allowed,"PIPELINE_STAGE SNAPSHOT_COMPLETE " + table + " 1234");
        WorkerDiagnostics.observeSnapshot(allowed,"PIPELINE_STAGE SNAPSHOT_COMPLETE private.object 42");
        WorkerDiagnostics.observeSnapshot(allowed,"PIPELINE_STAGE SNAPSHOT_COMPLETE " + table + " 9999999999999999999");

        var page=WorkerDiagnostics.nodePage(logs,"",1,null,null,"orders"::equals);
        var rows=(List<?>)page.get("events");
        JsonNode latest=(JsonNode)rows.getFirst();
        assertEquals("orders",latest.path("taskId").asText());
        assertEquals("SNAPSHOT_COMPLETE",latest.path("event").asText());
        assertEquals(table,latest.path("tableReference").asText());
        assertEquals("1234",latest.path("snapshotRows").asText());
        assertEquals(latest.path("id").asText(),page.get("nextCursor"));

        var taskPage=WorkerDiagnostics.page(allowed,"",1,null);
        assertEquals(latest.path("id").asText(),taskPage.get("nextCursor"));

        var older=WorkerDiagnostics.nodePage(logs,(String)page.get("nextCursor"),1,null,null,"orders"::equals);
        assertEquals("SNAPSHOT_STARTED",((JsonNode)((List<?>)older.get("events")).getFirst()).path("event").asText());
        assertNull(older.get("nextCursor"));
        assertTrue(((List<?>)WorkerDiagnostics.nodePage(logs,"",10,"restricted",null,"orders"::equals)
                .get("events")).isEmpty());

        WorkerDiagnostics.observeTarget(allowed,"TARGET_SNAPSHOT_DELIVERED replica");
        var target = WorkerDiagnostics.page(allowed,"",10,"replica");
        var delivered = (JsonNode)((List<?>)WorkerDiagnostics.nodePage(logs,"",1,"orders",null,"orders"::equals)
                .get("events")).getFirst();
        assertEquals("TARGET_SNAPSHOT_DELIVERED",delivered.path("event").asText());
        assertEquals("replica",delivered.path("subscriptionId").asText());
        assertEquals(delivered.path("id"),Codec.JSON.valueToTree(target).path("events").get(0).path("id"));
    }

    @Test void controllerExposesTaskAndNodeHistoryAndAuditsCleanup() throws Exception {
        var config=new PlatformConfig();
        config.authToken=PlatformTest.TOKEN;
        config.port=0;
        config.autoStart=false;
        config.tasksDirectory=logs.resolve("tasks").toString();
        config.dataDirectory=logs.resolve("data").toString();
        config.users.add(PlatformTest.user("diagnostic-viewer",PlatformConfig.Role.VIEWER,"viewer-fixture-token-long-enough"));
        try(TaskService service=new TaskService(config,new PlatformTest.Backend(),new PlatformTest.Workers());
            ConsoleServer server=new ConsoleServer(config,service)) {
            service.create(io.github.rivomesh.Model.JSON.writeValueAsString(PlatformTest.task("orders")),"orders_create");
            Path workerLog=Path.of(config.dataDirectory,"logs","orders.log");
            WorkerDiagnostics.append(workerLog,WorkerDiagnostics.Event.SNAPSHOT_STARTED,null);
            var old=workerLog.resolveSibling("orders.log.events.1");
            Files.writeString(old,"older fixture");
            Files.setLastModifiedTime(old,FileTime.from(Instant.now().minus(Duration.ofDays(8))));
            server.start();
            String base="http://127.0.0.1:"+server.port(),taskRoute="/api/tasks/orders/diagnostics";
            String nodeRoute="/api/nodes/"+service.workspaceMetricsNodeId()+"/diagnostics";
            var task=PlatformTest.http(base,taskRoute,PlatformTest.TOKEN,null,null);
            var node=PlatformTest.http(base,nodeRoute+"?taskId=orders",PlatformTest.TOKEN,null,null);
            assertEquals(200,task.status,task.text);
            assertEquals(200,node.status,node.text);
            assertTrue(task.text.contains("SNAPSHOT_STARTED"));
            assertTrue(node.text.contains("SNAPSHOT_STARTED"));
            assertEquals(403,PlatformTest.http(base,nodeRoute,"viewer-fixture-token-long-enough",null,null).status);
            var clean=PlatformTest.http(base,taskRoute,PlatformTest.TOKEN,"{\"days\":7}","prune_old_logs");
            assertEquals(200,clean.status,clean.text);
            assertTrue(clean.text.contains("\"removedSegments\":1"));
            assertFalse(Files.exists(old));
            assertTrue(Files.exists(workerLog.resolveSibling("orders.log.events")));
            assertTrue(PlatformTest.http(base,"/api/audit?action=PRUNE_DIAGNOSTIC_LOGS",PlatformTest.TOKEN,null,null)
                    .text.contains("PRUNE_DIAGNOSTIC_LOGS"));
        }
    }

    @Test void cleanupRemovesOnlyOldRotatedDiagnosticSegments() throws Exception {
        var raw=logs.resolve("orders.log");
        var rotated=logs.resolve("orders.log.events.1");
        var nodeRotated=logs.resolve("node-diagnostics.jsonl.1");
        var current=logs.resolve("orders.log.events");
        var rawRotated=logs.resolve("orders.log.1");
        var journal=logs.resolve("orders.journal");
        var recent=logs.resolve("orders.log.target-events.1");
        for (Path path : List.of(rotated,nodeRotated,current,rawRotated,journal,recent)) Files.writeString(path,"fixture");
        var old=FileTime.from(Instant.now().minus(Duration.ofDays(14)));
        for (Path path : List.of(rotated,nodeRotated,current,rawRotated,journal)) Files.setLastModifiedTime(path,old);
        Instant cutoff=Instant.now().minus(Duration.ofDays(7));

        assertEquals(1,WorkerDiagnostics.pruneTask(raw,cutoff));
        assertEquals(1,WorkerDiagnostics.pruneNode(logs,cutoff));
        assertFalse(Files.exists(rotated));
        assertFalse(Files.exists(nodeRotated));
        for (Path path : List.of(current,rawRotated,journal,recent)) assertEquals("fixture",Files.readString(path));
        assertThrows(IllegalArgumentException.class,()->WorkerDiagnostics.cleanupCutoff(Instant.now().toString()));
    }

    @Test void rotationRetainsOlderEventsWithinTheSizeLimit() throws Exception {
        Path raw=logs.resolve("orders.log");
        Path current=logs.resolve("orders.log.events");
        String fullSegment="x".repeat(64*1024-8);
        Files.writeString(current,fullSegment);
        Path existing=logs.resolve("orders.log.events.1");
        Files.writeString(existing,"previous segment");

        WorkerDiagnostics.append(raw,WorkerDiagnostics.Event.SNAPSHOT_COMPLETE,null);

        assertEquals("previous segment",Files.readString(logs.resolve("orders.log.events.2")));
        assertEquals(fullSegment,Files.readString(existing));
        var result=WorkerDiagnostics.page(raw,"",20,null);
        assertEquals(1,((List<?>)result.get("events")).size());
    }
}
