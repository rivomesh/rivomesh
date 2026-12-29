package io.github.rivomesh.platform;

import io.github.rivomesh.cdc.PipelineFailure.Phase;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class WorkerDiagnosticsTest {
    @Test void exportsJdbcChainAndSuppressedErrorsWithoutMessages() throws Exception {
        Path log = directory.resolve("batch.log");
        var batch = new java.sql.BatchUpdateException("private-row","23000",1,new int[0]);
        var next = new java.sql.SQLException("private-value","23502",7);
        batch.setNextException(next);
        batch.addSuppressed(new java.net.SocketTimeoutException("private-host"));
        next.initCause(batch);
        WorkerDiagnostics.recordFailure(log,"TARGET_PAUSED","SQL_23000_1","target-1",batch);
        var context = WorkerDiagnostics.failureContexts(log,java.util.Set.of("target-1")).getFirst();
        assertEquals(3,context.path("causes").size());
        assertEquals("CONSTRAINT",context.at("/causes/1/category").asText());
        assertEquals("TIMEOUT",context.at("/causes/2/category").asText());
        var exported = WorkerDiagnostics.bundleEvents(log,java.util.Set.of("target-1"));
        assertTrue(exported.toString().contains("23502"));
        assertFalse(exported.toString().contains("private"));
        assertEquals("JDBC_NEXT",context.at("/causes/1/relation").asText());
        assertEquals("23502",context.at("/causes/1/sqlState").asText());
        assertEquals("SUPPRESSED",context.at("/causes/2/relation").asText());
        assertFalse(context.toString().contains("private"));
    }

    @Test void exportsCoordinatorOrderingWithoutFramePayload() throws Exception {
        Path log = directory.resolve("order.log");
        WorkerDiagnostics.observeFailure(log, """
                {"at":"2026-12-07T02:12:14Z","phase":"SOURCE_DECODE","code":"GAUSSDB_CDC_CSN_ORDER_INVALID",
                 "gaussCnOrder":{"kind":"REPEATED_CSN","lastCsn":"20","nextCsn":"20","wirePosition":"20",
                 "currentCsn":"0","payload":"secret"}}
                """);
        var context = WorkerDiagnostics.failureContexts(log, java.util.Set.of()).getFirst();
        assertEquals("REPEATED_CSN",context.at("/gaussCnOrder/kind").asText());
        assertFalse(context.toString().contains("secret"));
    }

    @Test void reportsReplayDivergenceWithoutIncludingRowContents() throws Exception {
        Path log = directory.resolve("mismatch.log");
        WorkerDiagnostics.observeFailure(log, """
                {"at":"2026-12-28T02:26:37Z","phase":"SOURCE_DECODE","code":"GAUSSDB_CDC_CSN_ORDER_INVALID",
                 "gaussCnOrder":{"kind":"NESTED_BEGIN","lastCsn":"20","currentCsn":"21","nextCsn":"22",
                 "wirePosition":"0","replayFailure":"MISMATCH","replayFrame":"BEGIN",
                 "expectedCsn":"20","observedCsn":"21","payload":"secret"}}
                """);
        var order = WorkerDiagnostics.failureContexts(log, java.util.Set.of()).getFirst().path("gaussCnOrder");
        assertEquals("BEGIN",order.path("replayFrame").asText());
        assertEquals("20",order.path("expectedCsn").asText());
        assertEquals("21",order.path("observedCsn").asText());
        assertFalse(order.has("payload"));
    }

    @Test void exportsOnlyValidatedOpenTransactionCounts() throws Exception {
        Path log = directory.resolve("nested.log");
        WorkerDiagnostics.observeFailure(log, """
                {"at":"2026-12-07T02:12:14Z","phase":"SOURCE_DECODE","code":"GAUSSDB_CDC_CSN_ORDER_INVALID",
                 "gaussCnOrder":{"kind":"NESTED_BEGIN","lastCsn":"20","nextCsn":"22","wirePosition":"0",
                 "currentCsn":"21","openRows":"2","openDdlFrames":"secret","replayFailure":"SLOT_BUSY"}}
                """);
        var order = WorkerDiagnostics.failureContexts(log, java.util.Set.of()).getFirst().path("gaussCnOrder");
        assertEquals("2", order.path("openRows").asText());
        assertFalse(order.has("openDdlFrames"));
        assertEquals("SLOT_BUSY",order.path("replayFailure").asText());
    }

    @Test void exportsOnlySafeCoordinatorFrameMetadata() throws Exception {
        Path log = directory.resolve("gauss-frame.log");
        WorkerDiagnostics.observeFailure(log, """
                {"at":"2026-12-07T02:12:14Z","phase":"SOURCE_DECODE","code":"GAUSSDB_CDC_TRANSACTION_INVALID",
                 "gaussCnFrame":{"kind":"ORPHAN_JSON","bytes":"128","wirePosition":"31107058778",
                 "currentCsn":"0","payload":"secret"}}
                """);
        var context = WorkerDiagnostics.failureContexts(log, java.util.Set.of()).getFirst();
        assertEquals("ORPHAN_JSON", context.path("gaussCnFrame").path("kind").textValue());
        assertEquals(4, context.path("gaussCnFrame").size());
        assertFalse(context.toString().contains("secret"));
    }

    @Test void controlHistoryBoundsTransitionsAndNeverExportsExceptionText() {
        var history = new WorkerDiagnostics.ControlEvents();
        for (long epoch=1;epoch<=30;epoch++) history.record("HEARTBEAT",null,epoch);
        history.record("VOTER","private-message",null);
        history.record("VOTER","private-message",null);
        assertEquals(25,history.snapshot().size());
        assertEquals("CONTROL_CONFLICT",history.snapshot().getFirst().get("code"));
        assertEquals("30",history.snapshot().get(1).get("epoch"));
        assertFalse(history.snapshot().toString().contains("private-message"));
    }

    @TempDir Path directory;

    @Test void rateBudgetCapsBurstsAndRefillsAtTheOwner(){
        WorkerDiagnostics.ReadBudget budget=new WorkerDiagnostics.ReadBudget();
        long start=-10_000_000L;
        for(int request=0;request<16;request++)assertTrue(budget.take(start));
        assertFalse(budget.take(start));
        assertFalse(budget.take(start+TimeUnit.MILLISECONDS.toNanos(124)));
        long refilled=start+TimeUnit.MILLISECONDS.toNanos(125);
        assertTrue(budget.take(refilled));
        assertFalse(budget.take(refilled));
        long later=start+TimeUnit.SECONDS.toNanos(10);
        for(int request=0;request<16;request++)assertTrue(budget.take(later));
        assertFalse(budget.take(later));
        assertTrue(new WorkerDiagnostics.ReadBudget().take(start));
    }

    @Test void pagesOnlyStructuredEventsAndKeepsAnAnchorAcrossNewEvents()throws Exception{
        Path log=directory.resolve("job.log");
        WorkerDiagnostics.append(log,WorkerDiagnostics.Event.CAPTURE_READY,null);
        WorkerDiagnostics.append(log,WorkerDiagnostics.Event.CAPTURE_FAILURE,Phase.SOURCE_DECODE);
        Files.write(log.resolveSibling("job.log.events"),
                "ca32cedd-d7d6-46ca-93c3-5a12e31bed1a 2026-11-18T00:00:00Z CAPTURE_FAILURE BUSINESS_VALUE\n"
                        .getBytes(StandardCharsets.UTF_8),StandardOpenOption.APPEND);

        Map<String,Object> first=WorkerDiagnostics.page(log,"",1,null);
        assertEquals("CAPTURE_FAILURE",event(first).get("event"));
        assertEquals("SOURCE_DECODE",event(first).get("phase"));
        assertFalse(first.toString().contains("BUSINESS_VALUE"));

        WorkerDiagnostics.append(log,WorkerDiagnostics.Event.RETRY,null);
        Map<String,Object> older=WorkerDiagnostics.page(log,(String)first.get("nextCursor"),1,null);
        assertEquals("CAPTURE_READY",event(older).get("event"));
        assertNull(older.get("nextCursor"));
        assertThrows(IllegalArgumentException.class,()->WorkerDiagnostics.page(log,"",26,null));
        assertEquals("DIAGNOSTICS_CURSOR_EXPIRED",assertThrows(TaskService.Conflict.class,
                ()->WorkerDiagnostics.page(log,"ca32cedd-d7d6-46ca-93c3-5a12e31bed1a",1,null)).getMessage());
    }

    @Test void historyRetainsKnownFailureCodesAndSupervisorEvents() throws Exception {
        Path log = directory.resolve("job.log");
        WorkerDiagnostics.captureFailure(log, Phase.SOURCE_CONNECT, "SOURCE_AUTHENTICATION_FAILED");
        WorkerDiagnostics.captureFailure(log, Phase.SOURCE_CONNECT, "SENSITIVE_UPPERCASE_MESSAGE");
        WorkerDiagnostics.supervisorEvent(log, WorkerDiagnostics.Event.WORKER_EXITED, 17);
        WorkerDiagnostics.supervisorEvent(log, WorkerDiagnostics.Event.WORKER_RESTARTING, null);

        Map<String,Object> page = WorkerDiagnostics.page(log, "", 10, null);
        List<?> records = (List<?>) page.get("events");
        assertEquals("WORKER_RESTARTING", ((Map<?,?>) records.get(0)).get("event"));
        assertEquals("17", ((Map<?,?>) records.get(1)).get("exitCode"));
        assertFalse(((Map<?,?>) records.get(2)).containsKey("code"));
        assertEquals("SOURCE_AUTHENTICATION_FAILED", ((Map<?,?>) records.get(3)).get("code"));
        assertFalse(Files.readString(directory.resolve("job.log.events")).contains("SENSITIVE_UPPERCASE_MESSAGE"));
    }

    @Test void captureFailuresRetainPublicGaussAndConnectionCodes() throws Exception {
        Path log = directory.resolve("gauss.log");
        for (String code : List.of(io.github.rivomesh.cdc.GaussTargetProfile.DISTRIBUTED_SOURCE_UNQUALIFIED,
                "GAUSSDB_CDC_SLOT_PROFILE_MISMATCH", "SOURCE_CONNECTION_TIMEOUT")) {
            WorkerDiagnostics.captureFailure(log, Phase.SOURCE_CONNECT, code);
            var failure = event(WorkerDiagnostics.page(log, "", 1, null));
            assertEquals(code, failure.get("code"));
            assertEquals("SOURCE_CONNECT", failure.get("phase"));
        }
    }

    @Test void retainsProductRecoveryEventNamesAndOnlyPublishesKnownCodes() throws Exception {
        Path log = directory.resolve("schema.log");
        Files.writeString(directory.resolve("schema.log.events"),
                "ca32cedd-d7d6-46ca-93c3-5a12e31bed1a 2026-11-18T00:00:00Z GAUSS_DDL_REPLAYED -\n");
        WorkerDiagnostics.productEvent(log, "GAUSS_DDL_AUTO_BLOCKED", "GAUSSDB_DDL_BATCH_UNSUPPORTED");
        var blocked = event(WorkerDiagnostics.page(log, "", 1, null, "DDL", null));
        assertEquals("GAUSS_DDL_AUTO_BLOCKED", blocked.get("event"));
        assertEquals("GAUSSDB_DDL_BATCH_UNSUPPORTED", blocked.get("code"));
        assertEquals("GAUSS_DDL_REPLAYED", ((Map<?, ?>) ((List<?>) WorkerDiagnostics.page(log, "", 2, null)
                .get("events")).getLast()).get("event"));
        WorkerDiagnostics.productEvent(log, "GAUSS_DDL_AUTO_BLOCKED", "PRIVATE_PAYLOAD");
        assertFalse(event(WorkerDiagnostics.page(log, "", 1, null)).containsKey("code"));
    }

    @Test void retryRecordsHaveTheirOwnReasonAndBackoff() throws Exception {
        Path log = directory.resolve("retry.log");
        WorkerDiagnostics.captureFailure(log, Phase.SOURCE_CONNECT, "SOURCE_CONNECTION_TIMEOUT");
        WorkerDiagnostics.observeRetry(log, "PIPELINE_RETRY PipelineFailure SOURCE_CONNECT SOURCE_CONNECTION_TIMEOUT 2000");
        WorkerDiagnostics.observeRetry(log, "PIPELINE_RETRY Busy JOURNAL_STORAGE JOURNAL_BUSY 2000");
        WorkerDiagnostics.observeRetry(log, "PIPELINE_RETRY PipelineFailure SOURCE_READ PRIVATE_PAYLOAD 2000");

        var busy = event(WorkerDiagnostics.page(log, "", 1, null, "JOURNAL_STORAGE", null));
        assertEquals("RETRY", busy.get("event"));
        assertEquals("JOURNAL_BUSY", busy.get("code"));
        assertEquals("2000", busy.get("retryDelayMillis"));
        assertEquals("SOURCE_CONNECTION_TIMEOUT",
                event(WorkerDiagnostics.page(log, "", 1, null, "SOURCE_CONNECT", null)).get("code"));
        assertFalse(event(WorkerDiagnostics.page(log, "", 1, null)).containsKey("code"));
        assertFalse(Files.readString(directory.resolve("retry.log.events")).contains("PRIVATE_PAYLOAD"));
    }

    @Test void legacyRetriesRecoverOnlyFromMatchingCompleteMarkers() throws Exception {
        Path log = directory.resolve("legacy.log");
        Path events = directory.resolve("legacy.log.events");
        Files.writeString(events, """
                ca32cedd-d7d6-46ca-93c3-5a12e31bed1a 2026-11-18T00:00:00Z CAPTURE_FAILURE SOURCE_CONNECT
                ca32cedd-d7d6-46ca-93c3-5a12e31bed1b 2026-11-18T00:00:00.002Z RETRY -
                ca32cedd-d7d6-46ca-93c3-5a12e31bed1c 2026-11-18T00:00:04Z RETRY -
                """);
        String raw = """
                PIPELINE_DIAGNOSTIC SOURCE_CONNECT SOURCE_CONNECTION_TIMEOUT
                PIPELINE_RETRY PipelineFailure
                PIPELINE_RETRY Busy
                """;
        Files.writeString(log, raw);
        assertEquals("SOURCE_CONNECTION_TIMEOUT", event(WorkerDiagnostics.page(log, "",
                1, null, "SOURCE_CONNECT", "2026-11-18T00:00:00Z")).get("code"));
        assertEquals("JOURNAL_BUSY", event(WorkerDiagnostics.page(log, "", 1, null, "JOURNAL_STORAGE", null)).get("code"));
        assertEquals("SOURCE_CONNECTION_TIMEOUT", event(WorkerDiagnostics.page(log,
                "ca32cedd-d7d6-46ca-93c3-5a12e31bed1c", 1, null)).get("code"));

        Files.writeString(log, raw.replace("SOURCE_CONNECT", "SOURCE_READ"));
        assertFalse(event(WorkerDiagnostics.page(log, "", 1, null)).containsKey("code"));
        assertEquals(raw.replace("SOURCE_CONNECT", "SOURCE_READ"), Files.readString(log));
    }

    @Test void targetPagesFilterBeforePaginationAndKeepOnlyPublicFailureCodes()throws Exception{
        Path log=directory.resolve("job.log");
        WorkerDiagnostics.append(log,WorkerDiagnostics.Event.CAPTURE_READY,null);
        WorkerDiagnostics.observeTarget(log,"TARGET_PAUSED pg SECRET_FROM_FAILURE_CODE");
        WorkerDiagnostics.observeTarget(log,"TARGET_PAUSED pg unexpected payload with spaces");
        WorkerDiagnostics.observeTarget(log,"TARGET_RETRYING PG TARGET_CONNECTION_RETRY");
        WorkerDiagnostics.observeTarget(log,"TARGET_RETRY_CLEARED pg");

        Map<String,Object> page=WorkerDiagnostics.page(log,"",1,"pg");
        assertEquals("pg",page.get("subscriptionId"));
        assertEquals("TARGET_RETRY_CLEARED",event(page).get("event"));
        String cursor=(String)page.get("nextCursor");
        Map<String,Object> prior=WorkerDiagnostics.page(log,cursor,1,"pg");
        assertEquals("TARGET_PAUSED",event(prior).get("event"));
        assertFalse(event(prior).containsKey("code"));
        assertNull(prior.get("nextCursor"));
        assertFalse(Files.readString(log.resolveSibling("job.log.target-events")).contains("SECRET"));
        var retry = event(WorkerDiagnostics.page(log,"",1,"PG"));
        assertEquals("TARGET_RETRYING",retry.get("event"));
        assertEquals("TARGET_CONNECTION_RETRY",retry.get("code"));
        assertEquals("CAPTURE_READY",event(WorkerDiagnostics.page(log,"",1,null)).get("event"));
        assertEquals("DIAGNOSTICS_CURSOR_EXPIRED",assertThrows(TaskService.Conflict.class,
                ()->WorkerDiagnostics.page(log,cursor,1,"PG")).getMessage());
        assertThrows(IllegalArgumentException.class,()->WorkerDiagnostics.page(log,"",1,"../pg"));
    }

    @Test void dateAndCategoryFiltersApplyBeforeSelectingAPage() throws Exception {
        Path log=directory.resolve("job.log");
        Files.writeString(log.resolveSibling("job.log.events"),"""
                ca32cedd-d7d6-46ca-93c3-5a12e31bed1a 2026-11-18T00:00:00Z CAPTURE_FAILURE SOURCE_DECODE
                ca32cedd-d7d6-46ca-93c3-5a12e31bed1b 2026-11-18T01:00:00Z CAPTURE_FAILURE SOURCE_DECODE
                ca32cedd-d7d6-46ca-93c3-5a12e31bed1c 2026-11-18T02:00:00Z CAPTURE_FAILURE SOURCE_READ
                ca32cedd-d7d6-46ca-93c3-5a12e31bed1d 2026-11-18T03:00:00Z CAPTURE_FAILURE SOURCE_DECODE
                """);
        String since="2026-11-18T01:00:00Z";
        var first=WorkerDiagnostics.page(log,"",1,null,"SOURCE_DECODE",since);
        assertEquals("2026-11-18T03:00:00Z",event(first).get("at"));
        var second=WorkerDiagnostics.page(log,(String)first.get("nextCursor"),1,null,"SOURCE_DECODE",since);
        assertEquals(since,event(second).get("at"));
        assertNull(second.get("nextCursor"));
        WorkerDiagnostics.observeTarget(log,"TARGET_PAUSED pg TARGET_WRITE_FAILED");
        WorkerDiagnostics.observeTarget(log,"TARGET_RETRY_CLEARED pg");
        assertEquals("TARGET_PAUSED",event(WorkerDiagnostics.page(log,"",1,"pg","TARGET_PAUSED",since)).get("event"));
        assertThrows(IllegalArgumentException.class,()->WorkerDiagnostics.page(log,"",1,"pg","SOURCE_DECODE",since));
        assertThrows(IllegalArgumentException.class,()->WorkerDiagnostics.page(log,"",1,null,null,"bad-time"));
    }

    private static Map<?,?> event(Map<String,Object> page){
        return (Map<?,?>)((List<?>)page.get("events")).get(0);
    }

    @Test void bundleExportsSqlStateAndKnownContextWithoutRawMessages() throws Exception {
        Path log = directory.resolve("task.log");
        var sql = new java.sql.SQLException("jdbc:test://password@host SELECT customer_record","42501",77);
        WorkerDiagnostics.recordFailure(log,"SOURCE_CONNECT","SOURCE_CONNECTION_PERMISSION_DENIED",null,sql);
        WorkerDiagnostics.recordFailure(log,"TARGET_RETRYING","TARGET_WRITE_FAILED","former-target",sql);
        WorkerDiagnostics.observeTarget(log,"TARGET_RETRYING current TARGET_WRITE_FAILED");
        WorkerDiagnostics.observeFailure(log,"""
                {"at":"2026-12-03T01:00:00Z","phase":"DDL","code":"PRIVATE_SECRET123",
                 "message":"select secret_column","gaussDdl":{"commitLsn":"F02/C5A5838","statements":1,"mixed":false,
                 "examples":[{"format":"TDDL","operation":"COMMENT","kind":"TABLE","sql":"COMMENT confidential"}]}}
                """);
        String exported = io.github.rivomesh.cdc.Codec.encode(WorkerDiagnostics.bundleEvents(log,java.util.Set.of("current")));
        assertTrue(exported.contains("42501"));
        assertTrue(exported.contains("vendorCode"));
        assertTrue(exported.contains("F02/C5A5838"));
        assertTrue(exported.contains("SOURCE_CONNECTION_PERMISSION_DENIED"));
        assertTrue(exported.contains("TARGET_WRITE_FAILED"));
        for (String privateValue : List.of("password","customer_record","secret_column","PRIVATE_SECRET123","confidential","former-target"))
            assertFalse(exported.contains(privateValue),privateValue);
    }

    @Test void exportsGaussSlotPositionWithoutAnUnrelatedSqlState() throws Exception {
        Path log = directory.resolve("gauss-csn.log");
        WorkerDiagnostics.observeFailure(log, """
                {"at":"2026-12-03T07:12:14Z","phase":"SOURCE_CONNECT","code":"GAUSSDB_CDC_SLOT_AHEAD_OF_JOURNAL",
                 "gaussSlotPosition":{"slot":"rm_dedicated","node":"dn2","requiredCsn":"9223372036854775810",
                 "confirmedCsn":"9223372036854775811","configuredStart":true,"message":"private driver message"}}
                """);
        var context = WorkerDiagnostics.failureContexts(log, java.util.Set.of()).getFirst();
        var position = context.path("gaussSlotPosition");
        assertEquals("9223372036854775811", position.path("confirmedCsn").textValue());
        assertEquals("dn2", position.path("node").textValue());
        assertTrue(position.path("configuredStart").booleanValue());
        assertFalse(context.toString().contains("private driver message"));
        assertTrue(context.path("causes").isEmpty());
    }

    @Test void retainsOnlyTheTwoDecimalGaussSnapshotPositions() throws Exception {
        Path log = directory.resolve("gauss-snapshot.log");
        WorkerDiagnostics.observeFailure(log, """
                {"at":"2026-12-07T02:12:14Z","phase":"SOURCE_READ","code":"GAUSSDB_CDC_SNAPSHOT_BEFORE_SLOT",
                 "gaussCnSnapshot":{"requiredCsn":"9223372036854775811","visibleThroughCsn":"9223372036854775810",
                 "message":"private driver message"}}
                """);
        var context = WorkerDiagnostics.failureContexts(log, java.util.Set.of()).getFirst();
        assertEquals("GAUSSDB_CDC_SNAPSHOT_BEFORE_SLOT", context.path("code").textValue());
        var snapshot = context.path("gaussCnSnapshot");
        assertEquals("9223372036854775811", snapshot.path("requiredCsn").textValue());
        assertEquals("9223372036854775810", snapshot.path("visibleThroughCsn").textValue());
        assertEquals(2, snapshot.size());
    }

    @Test void exportsTheCoordinatorDdlCommitAsADecimalCsn() throws Exception {
        Path log = directory.resolve("gauss-cn-ddl.log");
        WorkerDiagnostics.observeFailure(log, """
                {"at":"2026-12-03T07:12:14Z","phase":"DDL","code":"GAUSSDB_DDL_STREAM_PROFILE_UNSUPPORTED",
                 "gaussDdl":{"commitCsn":"9223372036854775810","statements":1,"mixed":false,
                 "examples":[{"format":"TDDL","operation":"ALTER","kind":"TABLE","sql":"private DDL"}]}}
                """);
        var context = WorkerDiagnostics.failureContexts(log, java.util.Set.of()).getFirst();
        assertEquals("GAUSSDB_DDL_STREAM_PROFILE_UNSUPPORTED",context.path("code").textValue());
        var ddl = context.path("gaussDdl");
        assertEquals("9223372036854775810",ddl.path("commitCsn").textValue());
        assertFalse(ddl.has("commitLsn"));
        assertFalse(ddl.path("examples").get(0).has("sql"));
    }

    @Test void recoversOnlyTheMatchingTerminalConnectionStackFromLegacyLogs() throws Exception {
        Path log = directory.resolve("sqlserver.log");
        WorkerDiagnostics.captureFailure(log, Phase.SOURCE_CONNECT, "SOURCE_CONNECTION_TIMEOUT");
        Files.writeString(log, """
                Released prior worker
                PIPELINE_DIAGNOSTIC SOURCE_CONNECT SOURCE_CONNECTION_TIMEOUT
                Exception in thread "main" io.github.rivomesh.cdc.PipelineFailure: SOURCE_CONNECT
                    at io.github.rivomesh.PipelineEngine.run(PipelineEngine.java:50)
                Caused by: java.sql.SQLTimeoutException: do not expose this driver message
                    at io.github.rivomesh.SqlServerCdcSource.requireHistory(SqlServerCdcSource.java:243)
                """);
        var page = WorkerDiagnostics.page(log, "", 1, null);
        var detail = ((Map<?,?>)page.get("sourceConnectionFailures")).get(event(page).get("id"));
        assertNotNull(detail);
        assertTrue(detail.toString().contains("requireHistory"));
        assertFalse(detail.toString().contains("driver message"));
        assertFalse(detail.toString().contains("sqlState"));

        WorkerDiagnostics.captureFailure(log, Phase.SOURCE_CONNECT, "SOURCE_CONNECTION_TIMEOUT");
        assertFalse(WorkerDiagnostics.page(log, "", 1, null).containsKey("sourceConnectionFailures"));
    }

    @Test void showsRecordedSqlStateAndVendorCodeWithTheRelatedSourceEvent() throws Exception {
        Path log = directory.resolve("source.log");
        WorkerDiagnostics.recordFailure(log,"SOURCE_CONNECT","SOURCE_CONNECTION_UNAVAILABLE",null,
                new java.sql.SQLException("private driver message","08001",77));
        WorkerDiagnostics.captureFailure(log, Phase.SOURCE_CONNECT, "SOURCE_CONNECTION_UNAVAILABLE");
        var page = WorkerDiagnostics.page(log,"",1,null);
        var detail = ((Map<?,?>)page.get("sourceConnectionFailures")).get(event(page).get("id"));
        assertNotNull(detail);
        assertTrue(detail.toString().contains("08001"));
        assertTrue(detail.toString().contains("77"));
        assertFalse(detail.toString().contains("private driver message"));
    }

    @Test void exposesColumnEvidenceAndTheOriginalErrorCodeWithoutDriverMessages() throws Exception {
        Path log=directory.resolve("schema.log");
        var detail=new io.github.rivomesh.cdc.SourceColumnFailure.Detail("app","orders","orgs","text[]","1009",-1,null);
        var failure=new io.github.rivomesh.cdc.SourceColumnFailure("GAUSSDB_CDC_COLUMN_TYPE_UNSUPPORTED",detail,
                new IllegalStateException("connector-secret-text"));
        WorkerDiagnostics.recordFailure(log,"SOURCE_DISCOVERY",failure.getMessage(),null,failure);
        var context=WorkerDiagnostics.failureContexts(log,java.util.Set.of()).getFirst();
        assertEquals("GAUSSDB_CDC_COLUMN_TYPE_UNSUPPORTED",context.path("code").asText());
        assertEquals("orders",context.path("sourceColumn").path("table").asText());
        assertEquals("text[]",context.path("sourceColumn").path("type").asText());
        assertEquals("1009",context.path("sourceColumn").path("oid").asText());
        assertFalse(context.toString().contains("connector-secret-text"));
        assertEquals("POSTGRESQL_TYPE_UNSUPPORTED",WorkerDiagnostics.publicCode("POSTGRESQL_TYPE_UNSUPPORTED"));
        assertEquals("POSTGRESQL_TIMESTAMP_OUT_OF_RANGE",
                WorkerDiagnostics.publicCode("POSTGRESQL_TIMESTAMP_OUT_OF_RANGE"));
    }
}
