package io.github.rivomesh;

import io.github.rivomesh.cdc.RowValues;
import io.github.rivomesh.cdc.SourceColumnFailure;
import io.github.rivomesh.cdc.TableSchema;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class GaussDbCnDecodingTest {
    @Test void missingBufferedCommitOnCnRereadCannotBecomeAnIdleCheckpoint() throws Exception {
        long durable = 31117987460L;
        var progress = new GaussDbCnProgress();
        var original = new GaussDbCnDecoding(10);
        original.accept(frame("BEGIN CSN: 31117987495 first_lsn: 0/10"),0);
        var buffered = original.accept(frame("COMMIT XID: 100"),31117987495L);
        assertNull(progress.select(buffered,false,durable,null,0));
        String interrupted = "BEGIN CSN: 31117987595 first_lsn: 0/20";
        original.accept(frame(interrupted),0);
        var failure = assertThrows(GaussDbCnDecoding.BoundaryFailure.class,
                () -> original.accept(frame("BEGIN CSN: 31117987716 first_lsn: 0/30"),0));
        assertTrue(progress.retry(failure,durable,null,1));
        var reread = new GaussDbCnDecoding(10);
        var packet = reread.accept(frame(interrupted),0);
        assertSame(failure,assertThrows(GaussDbCnDecoding.BoundaryFailure.class,
                () -> progress.verifying(reread.openCsn(),packet,durable,2)));
        var fields=assertInstanceOf(Map.class,failure.contextValue());
        assertEquals("MISMATCH",fields.get("replayFailure"));
        assertEquals("BEGIN",fields.get("replayFrame"));
        assertEquals("31117987495",fields.get("expectedCsn"));
        assertEquals("31117987595",fields.get("observedCsn"));
        assertSame(failure,assertThrows(GaussDbCnDecoding.BoundaryFailure.class,
                () -> progress.select(null,false,durable,null,GaussDbCnProgress.FLUSH_NANOS+3)));
    }

    @Test void interruptedCnStreamRequiresMatchingCommitBeforeResumingAtFollowingBegin() throws Exception {
        long durable = 31107793116L;
        var progress = new GaussDbCnProgress();
        var original = new GaussDbCnDecoding(10);
        String first = "BEGIN CSN: 31107793128 first_lsn: 0/12";
        String next = "BEGIN CSN: 31107793135 first_lsn: 0/13";
        original.accept(frame(first),0);
        var error = assertThrows(GaussDbCnDecoding.BoundaryFailure.class,()->original.accept(frame(next),0));
        assertTrue(progress.retry(error,durable,null,0));
        var replay = new GaussDbCnDecoding(10);
        for (String packet : List.of(first,"COMMIT XID: 101",next)) {
            var commit = replay.accept(frame(packet),packet.startsWith("COMMIT") ? 31107793128L : 0);
            assertTrue(progress.verifying(replay.openCsn(),commit,durable,1));
            if (!packet.equals(next)) assertSame(error,progress.pendingProof());
        }
        assertNull(progress.pendingProof());
        var complete = replay.accept(frame("COMMIT XID: 102"),31107793135L);
        assertFalse(progress.verifying(replay.openCsn(),complete,durable,2));
        assertNull(progress.select(complete,false,durable,null,2));
        assertEquals(31107793135L,progress.select(null,false,durable,null,2+GaussDbCnProgress.FLUSH_NANOS).csn());
        assertFalse(progress.retry(error,durable,null,3));
    }

    @Test void releaseWaitOnlyRetriesRecognizedSlotContention() throws Exception {
        var stages = new java.util.ArrayList<String>();
        var attempts = new java.util.concurrent.atomic.AtomicInteger();
        GaussDbCdcSource.awaitCoordinatorRelease(() -> {
            if (attempts.getAndIncrement() == 0)
                throw new java.sql.SQLTransientException("GAUSSDB_CDC_SLOT_IN_USE","55P03");
        },(stage,n)->stages.add(stage),"WAIT_DDL_SLOT");
        assertEquals(2,attempts.get());
        assertEquals(List.of("WAIT_DDL_SLOT"),stages);
        for (var error : List.of(new java.sql.SQLTransientException("OTHER_LOCK","55P03"),
                new java.sql.SQLTransientException("GAUSSDB_CDC_SLOT_IN_USE","08006"),
                new java.sql.SQLException("GAUSSDB_CDC_CN_SLOT_INVALID"))) {
            assertSame(error,assertThrows(java.sql.SQLException.class,()->
                GaussDbCdcSource.awaitCoordinatorRelease(()->{throw error;},(stage,n)->fail(stage),"WAIT_TASK_LOCK")));
        }
    }

    @Test void captureFiltersOnlyClosedEmptyTransactionsAndPreservesIncompleteRows() throws Exception {
        var decoder = new GaussDbCnDecoding(10);
        decoder.accept(frame("BEGIN CSN: 31107672957 first_lsn: 0/12"),0);
        var empty = decoder.accept(frame("COMMIT XID: 100"),31107672957L);
        assertTrue(GaussDbCdcSource.skipEmptyCommit(empty,31107672956L,null));
        assertTrue(GaussDbCdcSource.skipEmptyCommit(empty,31107672957L,null));
        decoder.accept(frame("BEGIN CSN: 31107673016 first_lsn: 0/13"),0);
        decoder.accept(frame(insert("orders","'row'")),0);
        decoder.accept(ByteBuffer.allocate(25).put(0,(byte)'h'),31107673082L);
        var failure = assertThrows(GaussDbCnDecoding.BoundaryFailure.class,
                () -> decoder.accept(frame("BEGIN CSN: 31107673082 first_lsn: 0/14"),0));
        assertEquals(Map.of("kind","NESTED_BEGIN","lastCsn","31107672957","currentCsn","31107673016",
                "nextCsn","31107673082","wirePosition","0","openRows","1","openDdlFrames","0"),failure.contextValue());
        assertEquals(31107673016L,decoder.openCsn());
        var data = decoder.accept(frame("COMMIT XID: 101"),31107673016L);
        assertFalse(GaussDbCdcSource.skipEmptyCommit(data,31107672957L,null));
        assertEquals(1,data.changes().size());
    }

    @Test void retainsOrderEvidenceWithoutAcceptingOverlappingOrRegressedFrames() throws Exception {
        var decoder = new GaussDbCnDecoding(10);
        decoder.accept(frame("BEGIN CSN: 20 first_lsn: 0/12"),20);
        var nested = assertThrows(GaussDbCnDecoding.BoundaryFailure.class,
                () -> decoder.accept(frame("BEGIN CSN: 21 first_lsn: 0/13"),21));
        assertTrue(nested.contextValue().toString().contains("NESTED_BEGIN"));
        assertEquals(20,decoder.accept(frame("COMMIT XID: 31"),20).csn());
        for (long next : List.of(20L,19L)) {
            var failure = assertThrows(GaussDbCnDecoding.BoundaryFailure.class,
                    () -> decoder.accept(frame("BEGIN CSN: "+next+" first_lsn: 0/15"),next));
            assertEquals(Map.of("kind",next==20?"REPEATED_CSN":"REGRESSED_CSN","lastCsn","20","currentCsn","0",
                    "nextCsn",""+next,"wirePosition",""+next),failure.contextValue());
            assertEquals("gaussCnOrder",failure.contextKey());
            assertFalse(decoder.inTransaction());
        }
    }

    @Test void textHeartbeatIsNotATransactionOrAnAcknowledgement() throws Exception {
        var decoder = new GaussDbCnDecoding(10);
        String heartbeat = "HeartBeat: latest_decode_lsn: 123/0, latest_flush_lsn: 123/ABCDEF12, "
                + "latest_decoded_wal_time: 2026-12-15 16:10:00.12345+08";
        assertNull(decoder.accept(frame(heartbeat), 1000));
        decoder.accept(frame("BEGIN CSN: 3 first_lsn: 0/1"), 1);
        assertNull(decoder.accept(frame(heartbeat), 1001));
        assertThrows(GaussDbCnDecoding.BoundaryFailure.class,
                () -> decoder.accept(frame(heartbeat+" extra"), 1002));
        assertEquals(3,decoder.accept(frame("COMMIT XID: 2"),3).csn());
    }

    @Test void acceptsPaddedBoundariesWithoutChangingRowsOrCommitChecks() throws Exception {
        var decoder = new GaussDbCnDecoding(10);
        assertNull(decoder.accept(frame(" \tBEGIN  CSN:\t31107058778  first_lsn: 908/6A7DB0D8\r\n"), 12));
        assertNull(decoder.accept(frame(insert("orders", "'  unchanged  '")), 13));
        var commit = decoder.accept(frame("\tCOMMIT  XID:  15504\n"), 31107058778L);
        assertEquals(31107058778L, commit.csn());
        assertEquals("  unchanged  ", commit.changes().getFirst().columns().getFirst().value());
    }

    @Test void rejectsUnframedDataWithoutExportingItsContents() throws Exception {
        var decoder = new GaussDbCnDecoding(10);
        for (var entry : Map.of("BEGIN CSN: 1 first_lsn: 0/1\nsecret", "INVALID_BEGIN",
                "COMMIT XID: 2", "ORPHAN_COMMIT", insert("orders", "'secret'"), "ORPHAN_JSON",
                "hsecret", "HEARTBEAT_CANDIDATE", "secret", "UNKNOWN").entrySet()) {
            var failure = assertThrows(GaussDbCnDecoding.BoundaryFailure.class,
                    () -> decoder.accept(frame(entry.getKey()), -1L));
            assertEquals("GAUSSDB_CDC_TRANSACTION_INVALID", failure.getMessage());
            var context = FailureDiagnostics.context("SOURCE_DECODE", failure.failureCode(), null, failure);
            assertEquals(Map.of("kind", entry.getValue(), "currentCsn", "0",
                    "wirePosition", "18446744073709551615", "bytes", "" + frame(entry.getKey()).remaining()),
                    context.sourceDiagnostics().get("gaussCnFrame"));
        }
        decoder.accept(frame("BEGIN CSN: 3 first_lsn: 0/1"), 1);
        var failure = assertThrows(GaussDbCnDecoding.BoundaryFailure.class,
                () -> decoder.accept(frame("COMMIT XID: 2 secret"), 3));
        assertTrue(failure.contextValue().toString().contains("INVALID_COMMIT"));
        assertEquals(3, decoder.accept(frame("COMMIT XID: 2"), 3).csn());
    }

    @Test void reconnectRequiresSustainedInactiveSlotsAndNoProgressOnAnyDn() {
        var health = new GaussDbCnSlots.StreamHealth();
        var idle = new GaussDbCnSlots.PrimarySlot("a","30",false,"1/10",false);
        var busy = new GaussDbCnSlots.PrimarySlot("b","30",true,"1/11",false);
        var partial = new GaussDbCnSlots.PrimarySlotReview(2,List.of(idle,busy),null,null);
        assertFalse(health.stalled(partial,Map.of()));
        assertFalse(health.stalled(partial,Map.of()));
        for (long time=10;time<15;time++)
            assertFalse(health.stalled(partial,Map.of("b",time)));
        var advancing = new GaussDbCnSlots.PrimarySlot("b","30",true,"1/12",false);
        assertFalse(health.stalled(new GaussDbCnSlots.PrimarySlotReview(2,List.of(idle,advancing),null,null),Map.of()));
        assertFalse(health.stalled(new GaussDbCnSlots.PrimarySlotReview(2,List.of(idle),"UNAVAILABLE",null),Map.of()));
        assertFalse(health.stalled(partial,Map.of()));
        assertFalse(health.stalled(partial,Map.of()));
        assertTrue(health.stalled(partial,Map.of()));
        health.reset();
        assertFalse(health.stalled(partial,Map.of()));
        for (long reader : new long[]{100, 10, 20, 30, 40, 40})
            assertFalse(health.stalled(partial,Map.of("b",1L),Map.of("b",reader)));
        assertTrue(health.stalled(partial,Map.of("b",1L),Map.of("b",40L)));
        assertFalse(health.stalled(partial,Map.of("b",1L),Map.of()));
        var active = new GaussDbCnSlots.PrimarySlotReview(1,List.of(busy),null,null);
        for (int i=0;i<4;i++) assertFalse(health.stalled(active,Map.of()));
    }

    @Test void selectsTheHighestUnsignedConfirmedCsnOnlyFromCompleteIdlePrimarySlots() {
        var left = new GaussDbCnSlots.PrimarySlot("dn1", "9223372036854775810", false, "1/11", false);
        var right = new GaussDbCnSlots.PrimarySlot("dn2", "9223372036854775811", false, "2/11", true);
        var active = new GaussDbCnSlots.PrimarySlot("dn2", right.confirmedCsn(), true, "2/11", true);
        assertEquals(right.confirmedCsn(), new GaussDbCnSlots.PrimarySlotReview(
                2, List.of(left, right), null, null).skipTo(left.confirmedCsn()));
        assertNull(new GaussDbCnSlots.PrimarySlotReview(2, List.of(left), null, null).skipTo(left.confirmedCsn()));
        assertNull(new GaussDbCnSlots.PrimarySlotReview(2, List.of(left, active), null, null).skipTo(left.confirmedCsn()));
        assertNull(new GaussDbCnSlots.PrimarySlotReview(2, List.of(left, right), null, null).skipTo(right.confirmedCsn()));
    }


    @Test void emitsBothNodeChangesInTheSameCommitAndParsesTextLiterals() throws Exception {
        var decoder = new GaussDbCnDecoding(10);
        assertNull(decoder.accept(frame("BEGIN CSN: 2014 first_lsn: 0/2816A28"), 12));
        assertNull(decoder.accept(frame(insert("orders", "'O''Reilly'")), 13));
        assertNull(decoder.accept(ByteBuffer.allocate(25).put(0, (byte) 'h'), 91000));
        assertNull(decoder.accept(frame(insert("events", "'同步'")), 14));
        var commit = decoder.accept(frame("COMMIT XID: 15504"), 2014);
        assertEquals(2014, commit.csn());
        assertEquals("15504", commit.xid());
        assertEquals(List.of("public.orders", "public.events"), commit.changes().stream().map(GaussDbSqlDecoding.Change::relation).toList());
        assertEquals("O'Reilly", commit.changes().getFirst().columns().getFirst().value());
        assertEquals("同步", commit.changes().getLast().columns().getFirst().value());
        assertEquals("C:\\tmp", GaussDbCnDecoding.textValue("E'C:\\\\tmp'"));
    }

    @Test void preservesNativeTimestampYearsInBothRowImagesAndJournalNormalization() {
        var table = new TableSchema();
        table.id = "deploy_exec";
        table.sourceEngine = "GAUSSDB";
        table.database = "app";
        table.name = "deploy_exec";
        var civil = new TableSchema.Column();
        civil.name = "end_time";
        civil.sourceType = "1114";
        PostgresFamilySql.configureType(civil, 1114, -1);
        var instant = new TableSchema.Column();
        instant.name = "updated_at";
        instant.sourceType = "1184";
        PostgresFamilySql.configureType(instant, 1184, -1);
        table.columns.addAll(List.of(civil, instant));
        table.properties.put("pg.oid." + civil.name, civil.sourceType);
        table.properties.put("pg.oid." + instant.name, instant.sourceType);

        String before = "10000-01-01 00:00:00.123456";
        String after = "10000-01-02 00:00:00.654321";
        var oldImage = List.of(new GaussDbSqlDecoding.Column(civil.name, "timestamp", before),
                new GaussDbSqlDecoding.Column(instant.name, "timestamptz", before + "+00"));
        var newImage = List.of(new GaussDbSqlDecoding.Column(civil.name, "timestamp", after),
                new GaussDbSqlDecoding.Column(instant.name, "timestamptz", after + "+00"));
        var update = new GaussDbSqlDecoding.Change("app.deploy_exec", "UPDATE", newImage, oldImage);
        var schema = Map.of("app.deploy_exec", table);
        var transaction = new GaussDbSqlDecoding.Transaction("21", 0x20, List.of(update));

        for (var profile : List.of(GaussDbCdcSource.TupleProfile.NATIVE_SQL,
                GaussDbCdcSource.TupleProfile.COORDINATOR)) {
            var event = GaussDbCdcSource.projectChanges(transaction, schema, "commit", profile).getFirst();
            assertEquals(List.of(before, before), event.before.stream().map(cell -> cell.value).toList());
            assertEquals(List.of(after, after), event.after.stream().map(cell -> cell.value).toList());
            assertTrue(RowValues.canonical(table, event.after).contains("+10000-01-02T00:00:00.654321"));
        }

        var invalid = new GaussDbSqlDecoding.Change("app.deploy_exec", "INSERT", List.of(
                new GaussDbSqlDecoding.Column(civil.name, "timestamp", "294277-01-01 00:00:00"), newImage.getLast()),
                List.of());
        var failure = assertThrows(SourceColumnFailure.class, () -> GaussDbCdcSource.projectChanges(
                new GaussDbSqlDecoding.Transaction("22", 0x21, List.of(invalid)), schema, "commit",
                GaussDbCdcSource.TupleProfile.COORDINATOR));
        assertEquals("POSTGRESQL_TIMESTAMP_OUT_OF_RANGE", failure.getMessage());
        assertEquals("end_time", failure.detail().column());
    }

    @Test void projectsExactValuesFromExtendedCoordinatorTypesInBothRowImages() throws Exception {
        var table = new io.github.rivomesh.cdc.TableSchema();
        table.id = "orders";
        table.database = "public";
        table.name = "orders";
        var names = List.of("amount", "payload", "service_date", "metric", "comment");
        var oids = List.of(1700, 17, 1082, 701, 90);
        var types = List.of("numeric", "bytea", "date", "double precision", "text");
        for (int i = 0; i < names.size(); i++) {
            var column = new io.github.rivomesh.cdc.TableSchema.Column();
            column.name = names.get(i);
            if (oids.get(i) == 90) {
                column.type = io.github.rivomesh.cdc.TableSchema.Type.STRING;
                column.sourceType = "GAUSSDB_CLOB";
            } else {
                PostgresFamilySql.configureType(column, oids.get(i), (24 << 16) + 6 + 4);
            }
            table.columns.add(column);
            table.properties.put("pg.oid." + column.name, Integer.toString(oids.get(i)));
        }
        var before = List.of("100000000000000000.000001", "\\x005c", "'2026-12-04'", "1.25", "'O''Reilly'");
        var after = List.of("100000000000000000.000002", "E'\\\\x00ff'", "2026-12-05", "2.5", "'更新'");
        var update = java.util.Map.of("table_name", "public.orders", "op_type", "UPDATE",
                "columns_name", names, "columns_type", types, "columns_val", after,
                "old_keys_name", names, "old_keys_type", types, "old_keys_val", before);
        var delete = java.util.Map.of("table_name", "public.orders", "op_type", "DELETE",
                "columns_name", List.of(), "columns_type", List.of(), "columns_val", List.of(),
                "old_keys_name", names, "old_keys_type", types, "old_keys_val", after);
        var decoder = new GaussDbCnDecoding(4);
        decoder.accept(frame("BEGIN CSN: 20 first_lsn: 0/12"), 20);
        decoder.accept(frame(io.github.rivomesh.cdc.Codec.encode(update)), 20);
        decoder.accept(frame(io.github.rivomesh.cdc.Codec.encode(delete)), 20);
        var commit = decoder.accept(frame("COMMIT XID: 31"), 20);
        var changes = GaussDbCdcSource.projectChanges(new GaussDbSqlDecoding.Transaction("31", 20, commit.changes()),
                java.util.Map.of("public.orders", table), "commit", GaussDbCdcSource.TupleProfile.COORDINATOR);
        assertEquals(List.of(before.getFirst(), "AFw=", "2026-12-04", "1.25", "O'Reilly"),
                changes.getFirst().before.stream().map(cell -> cell.value).toList());
        assertEquals(List.of(after.getFirst(), "AP8=", "2026-12-05", "2.5", "更新"),
                changes.getFirst().after.stream().map(cell -> cell.value).toList());
        assertEquals(changes.getFirst().after, changes.getLast().before);
    }

    @Test void rejectsMismatchedCommitOffsetAndInterruptedOrOversizedTransactions() throws Exception {
        var decoder = new GaussDbCnDecoding(1);
        decoder.accept(frame("BEGIN CSN: 20 first_lsn: 0/12"), 20);
        assertEquals("GAUSSDB_CDC_COMMIT_CSN_MISMATCH", assertThrows(IllegalStateException.class,
                () -> decoder.accept(frame("COMMIT XID: 31"), 21)).getMessage());
        assertEquals("GAUSSDB_CDC_CSN_ORDER_INVALID", assertThrows(IllegalStateException.class,
                () -> decoder.accept(frame("BEGIN CSN: 22 first_lsn: 0/15"), 22)).getMessage());
        decoder.accept(frame(insert("orders", "'value'")), 20);
        assertEquals("GAUSSDB_CDC_TRANSACTION_TOO_LARGE", assertThrows(IllegalStateException.class,
                () -> decoder.accept(frame(insert("events", "'value'")), 20)).getMessage());
    }

    @Test void coordinatorStreamRejectsNonUtf8BytesInsteadOfReplacingThem() throws Exception {
        var decoder = new GaussDbCnDecoding(2);
        assertNull(decoder.accept(frame("BEGIN CSN: 20 first_lsn: 0/12"), 20));
        var invalid = ByteBuffer.wrap(new byte[] {(byte) 0xc3, (byte) 0x28});
        assertEquals("GAUSSDB_CDC_SOURCE_TEXT_NOT_UTF8", assertThrows(java.io.IOException.class,
                () -> decoder.accept(invalid, 20)).getMessage());
    }

    @Test void reportsTextAndJsonDdlOnlyAtTheVerifiedCommitWithoutEmittingRowChanges() throws Exception {
        var decoder = new GaussDbCnDecoding(10);
        String csn = "9223372036854775810";
        long position = Long.parseUnsignedLong(csn);
        assertNull(decoder.accept(frame("BEGIN CSN: "+csn+" first_lsn: 0/2816A28"),12));
        assertNull(decoder.accept(frame(insert("orders", "'private row value'")),13));
        String alter = io.github.rivomesh.cdc.Codec.encode(java.util.Map.of("TDDL",
                "ALTER TABLE public.orders ALTER COLUMN code SET DATA TYPE pg_catalog.\"varchar\"(100) USING code"));
        assertNull(decoder.accept(frame(alter),14));
        assertNull(decoder.accept(frame("""
                {"JDDL":{"fmt":"COMMENT ON COLUMN %{relation}D.%{column}I IS %{comment}L","comment":"private comment"}}
                """),15));
        assertEquals("GAUSSDB_CDC_COMMIT_CSN_MISMATCH",assertThrows(IllegalStateException.class,
                () -> decoder.accept(frame("COMMIT XID: 15504"),position+1)).getMessage());
        var commit = decoder.accept(frame("COMMIT XID: 15504"),position);
        var blocked = new GaussDbCnDecoding.DdlBlocked(commit.ddl(),GaussDbLogicalDdl.DISTRIBUTED_REPLAY_UNSUPPORTED);
        assertEquals("GAUSSDB_DDL_STREAM_PROFILE_UNSUPPORTED",PipelineEngine.sourceErrorCode(blocked));
        var context = FailureDiagnostics.context("DDL",blocked.getMessage(),null,blocked);
        var evidence = (GaussDbLogicalDdl.Observation) context.sourceDiagnostics().get("gaussDdl");
        assertEquals(csn,evidence.commitCsn());
        assertNull(evidence.commitLsn());
        assertEquals(2,evidence.statements());
        assertTrue(evidence.mixed());
        assertEquals(List.of(
                new GaussDbLogicalDdl.Statement(GaussDbLogicalDdl.Format.TDDL,GaussDbLogicalDdl.Operation.ALTER,GaussDbLogicalDdl.Kind.TABLE,"T1.C1 VARCHAR(100)"),
                new GaussDbLogicalDdl.Statement(GaussDbLogicalDdl.Format.JDDL,GaussDbLogicalDdl.Operation.COMMENT,GaussDbLogicalDdl.Kind.COLUMN)),
                evidence.examples());
        assertTrue(evidence.transactionDigest().matches("[a-f0-9]{64}"));
        String json = io.github.rivomesh.cdc.Codec.encode(context);
        assertFalse(json.contains("private row value"));
        assertFalse(json.contains("private comment"));
        assertFalse(json.contains("ALTER TABLE public.orders"));
    }

    @Test void unrelatedCommentBatchRetainsTheVerifiedCoordinatorBoundary() throws Exception {
        var decoder = new GaussDbCnDecoding(20);
        decoder.accept(frame("BEGIN CSN: 30 first_lsn: 0/12"),29);
        for (int i=0;i<12;i++) {
            String object = i==0 ? "TABLE other.notes" : "COLUMN other.notes.c"+i;
            decoder.accept(frame("{\"TDDL\":\"COMMENT ON "+object+" IS 'note'\"}"),30);
        }
        var ddl = decoder.accept(frame("COMMIT XID: 75"),30);
        assertTrue(GaussDbDdlBatch.outsideCaptureScope(ddl.ddl(),Map.of("app",List.of("orders"))));
        assertFalse(GaussDbDdlBatch.outsideCaptureScope(ddl.ddl(),Map.of("other",List.of("notes"))));
        assertFalse(GaussDbDdlBatch.outsideCaptureScope(new GaussDbSqlDecoding.DdlCommit("75",30,
                ddl.ddl().frames(),true),Map.of("app",List.of("orders"))));
        var original = new io.github.rivomesh.api.SourcePosition(1,"GAUSSDB","source",Map.of("csn","30"));
        var resume = GaussDbDdlBatch.approvedPosition(original,ddl.ddl());
        assertEquals("30",resume.getPayload().get("csn"));
        assertEquals(ddl.ddl().digest(),resume.getPayload().get("approvedDdl"));
        String digest = resume.getPayload().get("approvedDdl");
        assertTrue(GaussDbCdcSource.verifiedApproval(ddl,30,digest,false));
    }

    @Test void automaticAdditionsRequireEmptyCompanionAndReproducibleInterval() throws Exception {
        var scope = Map.of("app",List.of("orders","items"));
        long csn = 31118702641L;
        for (boolean complete : List.of(true,false)) {
            var decoder = new GaussDbCnDecoding(10);
            decoder.accept(frame("BEGIN CSN: "+csn+" first_lsn: 0/12"),csn);
            for (String table : scope.get("app"))
                decoder.accept(frame("{\"TDDL\":\"ALTER TABLE app."+table+" ADD COLUMN version bigint NOT NULL DEFAULT 1\"}"),csn);
            for (String table : complete ? scope.get("app") : List.of("orders"))
                decoder.accept(frame("{\"TDDL\":\"COMMENT ON COLUMN app."+table+".version IS 'v'\"}"),csn);
            var first = decoder.accept(frame("COMMIT XID: 75"),csn);
            var rows = new GaussDbCnDecoding.Commit("76",csn,List.of(),null);
            assertEquals(complete,GaussDbCdcSource.canCrossCheck(first,rows,false,scope));
            var row = new GaussDbSqlDecoding.Change("app.orders","INSERT",List.of(),List.of());
            assertFalse(GaussDbCdcSource.canCrossCheck(first,new GaussDbCnDecoding.Commit("76",csn,List.of(row),null),false,scope));
            var repeated = new GaussDbCdcSource.ProofPass(first,csn+1);
            assertEquals(64,GaussDbCdcSource.intervalProof(first,rows,repeated,new GaussDbCdcSource.ProofPass(rows,csn+1)).length());
            assertThrows(IllegalStateException.class,()->GaussDbCdcSource.intervalProof(first,rows,repeated,
                    new GaussDbCdcSource.ProofPass(new GaussDbCnDecoding.Commit("77",csn,List.of(),null),csn+1)));
        }
    }

    @Test void automaticCommentOnlyProofRequiresEntirelyUnsubscribedComments() throws Exception {
        var decoder = new GaussDbCnDecoding(10);
        var scope = Map.of("app",List.of("orders"));
        long csn = 30;
        for (String statement : List.of("COMMENT ON COLUMN app.notes.label IS 'label'",
                "COMMENT ON COLUMN app.orders.label IS 'label'", "ALTER TABLE app.notes DROP COLUMN label",
                "COMMENT ON TABLE notes IS 'note'")) {
            decoder.accept(frame("BEGIN CSN: "+csn+" first_lsn: 0/12"),csn);
            decoder.accept(frame("{\"TDDL\":\"COMMENT ON TABLE app.notes IS 'note'\"}"),csn);
            decoder.accept(frame("{\"TDDL\":\""+statement+"\"}"),csn);
            var first = decoder.accept(frame("COMMIT XID: 75"),csn);
            var rows = new GaussDbCnDecoding.Commit("76",csn,List.of(),null);
            assertEquals(csn==30,GaussDbCdcSource.canCrossCheck(first,rows,false,scope));
            assertFalse(GaussDbCdcSource.canCrossCheck(first,rows,false,Map.of()));
            assertFalse(GaussDbCdcSource.canCrossCheck(first,new GaussDbCnDecoding.Commit("76",csn+1,List.of(),null),false,scope));
            var row = new GaussDbSqlDecoding.Change("app.orders","INSERT",List.of(),List.of());
            var data = new GaussDbCnDecoding.Commit("76",csn,List.of(row),null);
            assertFalse(GaussDbCdcSource.canCrossCheck(first,data,false,scope));
            var ddlPass = new GaussDbCdcSource.ProofPass(first,csn+1);
            var rowPass = new GaussDbCdcSource.ProofPass(data,csn+1);
            assertThrows(IllegalStateException.class,()->GaussDbCdcSource.intervalProof(first,rows,ddlPass,rowPass));
            csn++;
        }
        assertTrue(GaussDbDdlBatch.allowedInterval(false,true,List.of()));
        assertFalse(GaussDbDdlBatch.allowedInterval(false,false,List.of()));
        assertFalse(GaussDbDdlBatch.allowedInterval(true,true,List.of()));
    }

    @Test void proofSkipsOnlyEarlierEmptyCommitsAndReportsXidMismatch() throws Exception {
        var decoder = new GaussDbCnDecoding(5);
        decoder.accept(frame("BEGIN CSN: 30 first_lsn: 0/12"),29);
        decoder.accept(frame("{\"TDDL\":\"COMMENT ON TABLE other.notes IS 'note'\"}"),30);
        var first = decoder.accept(frame("COMMIT XID: 75"),30);
        var mismatch = new GaussDbCnDecoding.Commit("76",30,List.of(),null);
        var exact = new GaussDbCnDecoding.Commit("75",30,List.of(),null);
        assertTrue(GaussDbCdcSource.skipEmptyCommit(exact,29,first.ddl().digest()));
        assertFalse(GaussDbCdcSource.skipEmptyCommit(exact,30,first.ddl().digest()));
        assertFalse(GaussDbCdcSource.skipEmptyCommit(first,29,first.ddl().digest()));
        assertThrows(IllegalStateException.class,()->GaussDbCdcSource.verifiedApproval(exact,30,first.ddl().digest(),true));
        var ddlPass = new GaussDbCdcSource.ProofPass(first,32);
        var rowPass = new GaussDbCdcSource.ProofPass(mismatch,32);
        assertEquals(64,GaussDbCdcSource.intervalProof(first,mismatch,ddlPass,rowPass).length());
        for (var invalid : List.of(new GaussDbCdcSource.ProofPass(mismatch,31),
                new GaussDbCdcSource.ProofPass(first,32),new GaussDbCdcSource.ProofPass(exact,32)))
            assertThrows(IllegalStateException.class,()->GaussDbCdcSource.intervalProof(first,mismatch,ddlPass,invalid));
        assertThrows(IllegalStateException.class,()->GaussDbCdcSource.intervalProof(first,mismatch,
                new GaussDbCdcSource.ProofPass(first,30),new GaussDbCdcSource.ProofPass(mismatch,30)));
        assertFalse(GaussDbCdcSource.proofBoundary(exact,null));
        assertFalse(GaussDbCdcSource.proofBoundary(exact,31L));
        assertTrue(GaussDbCdcSource.proofBoundary(first,null));
        assertTrue(GaussDbCdcSource.proofBoundary(mismatch,30L));
        assertEquals("GAUSSDB_DDL_ROW_XID_MISMATCH",new GaussDbCdcSource.RowProofFailure(first,mismatch).failureCode());
        assertThrows(IllegalStateException.class,()->GaussDbCdcSource.proofBoundary(first,31L));
        decoder.accept(frame("BEGIN CSN: 31 first_lsn: 0/12"),31);
        decoder.accept(frame(insert("orders","'test'")),31);
        var changed = decoder.accept(frame("COMMIT XID: 76"),31);
        assertFalse(GaussDbCdcSource.skipEmptyCommit(changed,30,first.ddl().digest()));
        assertTrue(GaussDbCdcSource.proofBoundary(changed,null));
        assertThrows(IllegalStateException.class,()->GaussDbCdcSource.proofBoundary(changed,32L));
    }

    @Test void reopensApprovedCsnFromCommonConfirmedPositionWithoutSkippingUnexpectedChanges() {
        var common = java.util.Set.of(20L);
        assertEquals(20L,GaussDbCdcSource.replayStart(10,30,"digest",common));
        assertEquals(30L,GaussDbCdcSource.replayStart(10,30,null,common));
        assertEquals(30L,GaussDbCdcSource.replayStart(21,30,"digest",common));
        assertEquals(30L,GaussDbCdcSource.replayStart(10,30,"digest",java.util.Set.of(20L,25L)));
        assertEquals(30L,GaussDbCdcSource.replayStart(10,30,"digest",java.util.Set.of()));
        assertEquals(Long.MAX_VALUE,GaussDbCdcSource.replayStart(10,Long.MIN_VALUE,"digest",java.util.Set.of(Long.MAX_VALUE)));
        var empty = new GaussDbCnDecoding.Commit("1",25,List.of(),null);
        assertTrue(GaussDbCdcSource.beforeApprovedBoundary(empty,20,30));
        assertFalse(GaussDbCdcSource.beforeApprovedBoundary(empty,20,25));
        var row = new GaussDbSqlDecoding.Change("app.orders","INSERT",List.of(),List.of());
        var data = new GaussDbCnDecoding.Commit("2",25,List.of(row),null);
        assertTrue(GaussDbCdcSource.beforeApprovedBoundary(data,25,30));
        var ddl = new GaussDbCnDecoding.Commit("3",25,List.of(),new GaussDbSqlDecoding.DdlCommit("3",25,List.of(),false));
        for (var unexpected : List.of(data,ddl,new GaussDbCnDecoding.Commit("4",31,List.of(),null)))
            assertEquals("GAUSSDB_DDL_BOUNDARY_CHANGED",assertThrows(IllegalStateException.class,
                    () -> GaussDbCdcSource.beforeApprovedBoundary(unexpected,20,30)).getMessage());
    }

    @Test void requiresTheSameEmptyCommitBeforeReplayingAndAcknowledgesOnlyTheProvenDigest() throws Exception {
        var decoder = new GaussDbCnDecoding(3);
        decoder.accept(frame("BEGIN CSN: 30 first_lsn: 0/12"),29);
        decoder.accept(frame("{\"TDDL\":\"TRUNCATE TABLE public.orders\"}"),30);
        var ddl = decoder.accept(frame("COMMIT XID: 75"),30);
        assertTrue(GaussDbCdcSource.sameEmptyCoordinatorCommit(ddl,new GaussDbCnDecoding.Commit("75",30,List.of(),null)));
        assertFalse(GaussDbCdcSource.sameEmptyCoordinatorCommit(ddl,new GaussDbCnDecoding.Commit("76",30,List.of(),null)));
        assertFalse(GaussDbCdcSource.sameEmptyCoordinatorCommit(ddl,new GaussDbCnDecoding.Commit("75",31,List.of(),null)));
        assertFalse(GaussDbCdcSource.sameEmptyCoordinatorCommit(ddl,ddl));
        var failure = new GaussDbCdcSource.RowProofFailure(ddl,new GaussDbCnDecoding.Commit("76",31,List.of(),null));
        assertEquals(Map.of("ddlCsn","30","rowCsn","31","sameXid","false","rowCount","0","hasDdl","false"),
                failure.contextValue());
        assertTrue(GaussDbCdcSource.verifiedApproval(ddl,30,ddl.ddl().digest(),true));
        assertEquals("GAUSSDB_DDL_BOUNDARY_CHANGED",assertThrows(IllegalStateException.class,
                () -> GaussDbCdcSource.verifiedApproval(ddl,30,"0".repeat(64),true)).getMessage());
    }

    @Test void countsDdlAndRowsTogetherAndRejectsInvalidDdlEnvelopes() throws Exception {
        var decoder = new GaussDbCnDecoding(2);
        decoder.accept(frame("BEGIN CSN: 30 first_lsn: 0/12"),29);
        assertEquals("GAUSSDB_DDL_FRAME_INVALID",assertThrows(java.io.IOException.class,
                () -> decoder.accept(frame("{\"JDDL\":{\"fmt\":123}}"),30)).getMessage());
        assertNull(decoder.accept(frame("{\"TDDL\":\"TRUNCATE TABLE public.orders\"}"),30));
        assertNull(decoder.accept(frame(insert("orders", "'value'")),30));
        assertEquals("GAUSSDB_CDC_TRANSACTION_TOO_LARGE",assertThrows(IllegalStateException.class,
                () -> decoder.accept(frame("{\"TDDL\":\"DROP TABLE public.orders\"}"),30)).getMessage());
    }

    @Test void coordinatorKeepsNativeArrayLiteralAndDistinguishesSqlNullFromTheStringNull() throws Exception {
        var decoder = new GaussDbCnDecoding(2);
        decoder.accept(frame("BEGIN CSN: 31 first_lsn: 0/12"),30);
        String nativeArray = "[0:2]={\"一\",NULL,\"NULL\"}";
        var fields=java.util.Map.of("table_name","app.orders","op_type","INSERT",
                "columns_name",List.of("label","quoted_array","native_array","absent","calendar_name","literal","number"),
                "columns_type",List.of("nvarchar2","text[]","_text","nvarchar2","character varying","character varying","smallint"),
                "columns_val",java.util.Arrays.asList("'名''称'","'"+nativeArray+"'",nativeArray,null,"null","'null'","null"),
                "old_keys_name",List.of(),"old_keys_type",List.of(),"old_keys_val",List.of());
        decoder.accept(frame(io.github.rivomesh.cdc.Codec.encode(fields)),31);
        var commit=decoder.accept(frame("COMMIT XID: 22"),31);
        var columns=commit.changes().getFirst().columns();
        assertEquals("名'称",columns.get(0).value());
        assertEquals(nativeArray,columns.get(1).value());
        assertEquals(nativeArray,columns.get(2).value());
        assertNull(columns.get(3).value());
        assertNull(columns.get(4).value());
        assertEquals("null",columns.get(5).value());
        assertNull(columns.get(6).value());
    }

    @Test void keepsSnapshotCsnHexDistinctFromDecimalSlotCsnAndUsesTheReplicationPort() {
        assertEquals(2014, GaussDbCnDecoding.csn("2014"));
        assertEquals(2014, GaussDbCnDecoding.exportedSnapshotCsn("7DE"));
        assertEquals(-1L, GaussDbCnDecoding.csn("18446744073709551615"));
        assertThrows(IllegalStateException.class, () -> GaussDbCnDecoding.csn("18446744073709551616"));
        assertEquals("jdbc:postgresql://[::1]:8001/irp?sslmode=verify-full",
                GaussDbCnSlots.replicationUrl("jdbc:postgresql://[::1]:8000/irp?sslmode=verify-full", null));
        assertEquals("jdbc:postgresql://cn:9001/irp",
                GaussDbCnSlots.replicationUrl("jdbc:postgresql://cn:8000/irp", 9001));
    }

    @Test void resolvesTruncatedSnapshotCsnFromThePinnedCnWindow() {
        long lowBits = GaussDbCnDecoding.exportedSnapshotCsn("3E1ED446");
        assertEquals(31_106_978_886L,
                GaussDbCnDecoding.resolveSnapshotCsn(lowBits, 31_106_978_883L, 31_106_978_896L));
        assertEquals(31_106_980_354L,
                GaussDbCnDecoding.resolveSnapshotCsn(
                        GaussDbCnDecoding.exportedSnapshotCsn("3E1EDA02"), 31_106_980_331L, 31_106_980_354L));
        assertEquals(0x8_0000_0000L,
                GaussDbCnDecoding.resolveSnapshotCsn(0, 0x7_ffff_ffffL, 0x8_0000_0001L));
        assertEquals(-2L, GaussDbCnDecoding.resolveSnapshotCsn(0xffff_fffeL, -3L, -1L));

        assertEquals(GaussDbCnDecoding.SNAPSHOT_CSN_UNPROVEN, assertThrows(IllegalStateException.class,
                () -> GaussDbCnDecoding.resolveSnapshotCsn(lowBits, 31_106_978_887L, 31_106_978_896L)).getMessage());
        assertThrows(IllegalStateException.class,
                () -> GaussDbCnDecoding.resolveSnapshotCsn(2, 2, 0x1_0000_0002L));
        assertThrows(IllegalStateException.class, () -> GaussDbCnDecoding.resolveSnapshotCsn(2, -1L, -1L));
    }

    private static String insert(String table, String value) {
        return """
                {"table_name":"public.%s","op_type":"INSERT","columns_name":["note"],"columns_type":["text"],
                 "columns_val":["%s"],"old_keys_name":[],"old_keys_type":[],"old_keys_val":[]}
                """.formatted(table, value);
    }

    private static ByteBuffer frame(String text) { return ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8)); }
}
