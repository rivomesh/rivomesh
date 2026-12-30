package io.github.rivomesh;

import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.Change;
import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.cdc.TargetProduct;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class GaussDbCdcSourceTest {
    @Test void primaryRouteRequiresExactSlotEndpointAndDatabaseIdentity() {
        var rule="task|slot|old:8000/test|123|1|54|new:8000";
        var url="jdbc:postgresql://old:8000/test";
        var route=GaussPrimaryRoute.find(rule,"task","slot",url);
        assertEquals("jdbc:postgresql://new:8000/test",route.url());
        route.verify(new GaussDbSnapshotSource.Identity("123","1","54"));
        assertThrows(IllegalStateException.class,()->route.verify(new GaussDbSnapshotSource.Identity("123","2","54")));
        assertTrue(GaussPrimaryRoute.find(rule,"other","slot",url)==null);
        assertThrows(IllegalArgumentException.class,()->GaussPrimaryRoute.find(rule,"task","other",url));
        assertThrows(IllegalArgumentException.class,()->GaussPrimaryRoute.find(rule,"task","slot",url+"x"));
        for(String invalid:List.of(rule+";"+rule,rule+"?ssl=false",rule.replace("new:8000","new:65536")))
            assertThrows(IllegalArgumentException.class,()->GaussPrimaryRoute.find(invalid,"task","slot",url));
    }

    @Test void retryHandshakeEofOnceButNeverAnAuthenticationRejection() throws Exception {
        for (var state : List.of("08001","28000")) {
            var attempts = new java.util.concurrent.atomic.AtomicInteger();
            var eof = new java.sql.SQLException("closed",state,new java.io.EOFException());
            assertSame(eof,assertThrows(java.sql.SQLException.class,()->GaussDbCdcSource.openTopologyProbe(()->{
                attempts.incrementAndGet();
                throw eof;
            })));
            assertEquals(state.equals("08001")?2:1,attempts.get());
        }
    }

    @Test void topologyRetriesOnlyOneTimedOutConnectionHandshake() throws Exception {
        var attempts = new java.util.concurrent.atomic.AtomicInteger();
        var timeout = new java.sql.SQLException("timeout","08001",new java.net.SocketTimeoutException());
        GaussDbCdcSource.openTopologyProbe(() -> {
            if (attempts.incrementAndGet()==1) throw timeout;
            return null;
        });
        assertEquals(2,attempts.get());
        attempts.set(0);
        assertEquals(timeout,assertThrows(java.sql.SQLException.class,()->GaussDbCdcSource.openTopologyProbe(()->{
            attempts.incrementAndGet();
            throw timeout;
        })));
        assertEquals(2,attempts.get());
        for (var failure : List.of(new java.sql.SQLException("auth","28000",new java.net.SocketTimeoutException()),
                new java.sql.SQLException("wrong endpoint","08001"),new java.sql.SQLException("slot busy","55P03"))) {
            attempts.set(0);
            assertEquals(failure,assertThrows(java.sql.SQLException.class,()->GaussDbCdcSource.openTopologyProbe(()->{
                attempts.incrementAndGet();
                throw failure;
            })));
            assertEquals(1,attempts.get());
        }
    }

    @Test void topologyRefusalBacksOffAndCannotLoopOrIgnoreShutdown() throws Exception {
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        var refused = new java.sql.SQLException("refused","08001",new java.net.ConnectException());
        GaussDbCdcSource.openTopologyProbe(() -> {
            if (calls.incrementAndGet() < 3) throw refused;
            return null;
        });
        assertEquals(3,calls.get());
        calls.set(0);
        GaussDbCdcSource.TopologyConnection down = () -> { calls.incrementAndGet(); throw refused; };
        assertSame(refused,assertThrows(java.sql.SQLException.class,()->GaussDbCdcSource.openTopologyProbe(down)));
        assertEquals(3,calls.get());
        try {
            Thread.currentThread().interrupt();
            assertSame(refused,assertThrows(java.sql.SQLException.class,()->GaussDbCdcSource.openTopologyProbe(down)));
            assertTrue(Thread.currentThread().isInterrupted());
            assertEquals(4,calls.get());
        } finally {
            Thread.interrupted();
        }
    }

    @Test void optInProfileBindsSlotAndStartToTheTaskFingerprint() {
        var config = config();
        config.validate();
        String fingerprint = config.fingerprint();
        config.source.legacyNativeOptions(GaussDbCaptureOptions.PROPERTY, GaussDbCaptureOptions.class).slot = "different_slot";
        assertNotEquals(fingerprint, config.fingerprint());
        config.source.legacyNativeOptions(GaussDbCaptureOptions.PROPERTY, GaussDbCaptureOptions.class).startLsn = "0/0";
        assertEquals("GAUSSDB_CDC_START_LSN_INVALID",
                assertThrows(IllegalArgumentException.class, config::validate).getMessage());
    }

    @Test void rejectsDatabaseSinksAndSnapshotModesForExperimentalCapture() {
        var config = config();
        config.targets.getFirst().syncMode = PipelineConfig.SyncMode.SNAPSHOT_ONLY;
        assertEquals("GAUSSDB_CDC_REQUIRES_INCREMENTAL_MESSAGE_TARGETS",
                assertThrows(IllegalArgumentException.class, config::validate).getMessage());
        config.targets.getFirst().syncMode = PipelineConfig.SyncMode.INCREMENTAL_ONLY;
        config.targets.getFirst().product = TargetProduct.fromName("POSTGRESQL");
        assertEquals("GAUSSDB_CDC_REQUIRES_INCREMENTAL_MESSAGE_TARGETS",
                assertThrows(IllegalArgumentException.class, config::validate).getMessage());
    }

    @Test void reordersCompleteImagesAndRejectsKeyOnlyUpdates() {
        var table = new TableSchema();
        table.id = "orders";
        table.version = 2;
        var id = new TableSchema.Column();
        id.name = "id";
        id.type = TableSchema.Type.INT64;
        var note = new TableSchema.Column();
        note.name = "note";
        note.type = TableSchema.Type.STRING;
        table.columns.addAll(List.of(id, note));
        table.properties.put("pg.oid.id", "20");
        table.properties.put("pg.oid.note", "25");
        var tables = Map.of("sales.orders", table);
        var key = new GaussDbSqlDecoding.Column("id", "bigint", "31");
        var before = new GaussDbSqlDecoding.Column("note", "text", "before");
        var after = new GaussDbSqlDecoding.Column("note", "text", "after");
        var update = new GaussDbSqlDecoding.Change("sales.orders", "UPDATE", List.of(after, key), List.of(before, key));
        Change event = GaussDbCdcSource.projectChanges(tx(update), tables, "commit", false).getFirst();
        assertEquals(List.of(Cell.value("31"), Cell.value("before")), event.before);
        assertEquals(List.of(Cell.value("31"), Cell.value("after")), event.after);
        assertEquals(2, event.schemaVersion);
        var partial = new GaussDbSqlDecoding.Change("sales.orders", "UPDATE", List.of(after, key), List.of(key));
        assertEquals("GAUSSDB_CDC_FULL_ROW_IMAGE_REQUIRED",
                assertThrows(IllegalStateException.class,
                        () -> GaussDbCdcSource.projectChanges(tx(partial), tables, "commit", false)).getMessage());
    }

    @Test void directDnKeepsMessageCaptureAndAllowsExistingPostgresSchemaReplay() {
        var config = config();
        config.source.legacyNativeOptions(GaussDbCaptureOptions.PROPERTY, GaussDbCaptureOptions.class).profile = GaussDbCdcSource.DISTRIBUTED_DN_PROFILE;
        config.source.legacyNativeOptions(GaussDbCaptureOptions.PROPERTY, GaussDbCaptureOptions.class).nodeName = "dn1";
        config.source.expectedVersion = GaussDbCdcSource.CENTRALIZED_B_KERNEL;
        config.validate();
        String previous = config.fingerprint();
        assertFalse(GaussDbDdlBatch.supports(GaussDbLegacySource.captureSettings(config)));
        assertEquals(previous,config.fingerprint());
        var target = config.targets.getFirst();
        target.setProductId("POSTGRESQL");
        target.url = "jdbc:postgresql://pg.example:5432/sales_pg";
        target.username = "writer";
        target.messaging = null;
        target.businessStructurePolicy = PipelineConfig.BusinessStructurePolicy.USE_EXISTING;
        config.validate();
        assertTrue(GaussDbDdlBatch.supports(GaussDbLegacySource.captureSettings(config)));
        assertFalse(PipelineConfig.fullHistoricalCapture(config.historicalCapture()));
    }

    @Test void centralizedBRequiresTheObservedKernelAndAnExistingPostgresTarget() throws Exception {
        var config = config();
        config.source.legacyNativeOptions(GaussDbCaptureOptions.PROPERTY, GaussDbCaptureOptions.class).profile = GaussDbCdcSource.CENTRALIZED_B_PROFILE;
        config.source.expectedVersion = GaussDbCdcSource.CENTRALIZED_B_KERNEL;
        var target = config.targets.getFirst();
        target.setProductId("POSTGRESQL");
        target.url = "jdbc:postgresql://pg.example:5432/sales_pg";
        target.username = "writer";
        target.messaging = null;
        assertEquals("GAUSSDB_CDC_REQUIRES_EXISTING_POSTGRES_TARGET",
                assertThrows(IllegalArgumentException.class, config::validate).getMessage());

        target.businessStructurePolicy = PipelineConfig.BusinessStructurePolicy.USE_EXISTING;
        config.validate();
        assertTrue(config.jdbcHistoricalStart(config.historicalCapture()));
        assertTrue(config.journalSettings().incrementalOnlyTargets.isEmpty());
        target.syncMode = PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL;
        target.businessStructurePolicy = PipelineConfig.BusinessStructurePolicy.CREATE_IF_MISSING;
        config.validate();
        assertTrue(PipelineConfig.fullHistoricalCapture(config.historicalCapture()));
        assertNotEquals("REVIEW", config.schemaPolicy("gaussDdlPolicy"));
        String fingerprint = config.fingerprint();
        config.readFlatHistoricalOption("gaussDdlPolicy", "REVIEW");
        config.validate();
        assertEquals("REVIEW", config.schemaPolicy("gaussDdlPolicy"));
        assertEquals(fingerprint,config.fingerprint());
        config.readFlatHistoricalOption("gaussDdlPolicy", "AUTO");
        assertNotEquals("REVIEW", config.schemaPolicy("gaussDdlPolicy"));
        target.syncMode = PipelineConfig.SyncMode.SNAPSHOT_ONLY;
        assertEquals("GAUSSDB_CDC_REQUIRES_EXISTING_POSTGRES_TARGET",
                assertThrows(IllegalArgumentException.class, config::validate).getMessage());
        target.syncMode = PipelineConfig.SyncMode.INCREMENTAL_ONLY;
        target.businessStructurePolicy = PipelineConfig.BusinessStructurePolicy.USE_EXISTING;
        config.source.expectedVersion = "505.2.2.SPC0800";
        assertEquals("GAUSSDB_CDC_CONFIG_INVALID",
                assertThrows(IllegalArgumentException.class, config::validate).getMessage());
    }

    @Test void coordinatorUsesDecimalCsnAndAllowsBothPostgresModes() {
        var config = config();
        config.source.expectedVersion = GaussDbCdcSource.CENTRALIZED_B_KERNEL;
        var options = config.source.legacyNativeOptions(GaussDbCaptureOptions.PROPERTY, GaussDbCaptureOptions.class);
        options.profile = GaussDbCdcSource.DISTRIBUTED_CN_PROFILE;
        options.startLsn = null;
        options.startCsn = "2014";
        config.source.structuredSourceOptions("postgresql").put("url", "jdbc:postgresql://cn1:8000,cn2:8000,cn3:8000/sales?sslmode=verify-full");
        var coordinator = GaussDbCnSlots.coordinatorUrl(config.source.structuredSourceOptions("postgresql").path("url").textValue());
        assertEquals("jdbc:postgresql://cn1:8000/sales?sslmode=verify-full", coordinator);
        assertEquals("jdbc:postgresql://cn1:8001/sales?sslmode=verify-full",
                GaussDbCnSlots.replicationUrl(coordinator, null));
        var target = config.targets.getFirst();
        target.setProductId("POSTGRESQL");
        target.url = "jdbc:postgresql://pg.example:5432/sales_pg";
        target.username = "writer";
        target.messaging = null;
        target.businessStructurePolicy = PipelineConfig.BusinessStructurePolicy.USE_EXISTING;
        config.validate();
        String prior = config.fingerprint();
        options.replicationPort = 9001;
        config.validate();
        assertNotEquals(prior, config.fingerprint());
        target.syncMode = PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL;
        target.businessStructurePolicy = PipelineConfig.BusinessStructurePolicy.CREATE_IF_MISSING;
        config.validate();
        assertTrue(PipelineConfig.fullHistoricalCapture(config.historicalCapture()));
        options.startCsn = "0/7DE";
        assertEquals("GAUSSDB_CDC_CSN_INVALID", assertThrows(IllegalArgumentException.class, config::validate).getMessage());
    }

    @Test void distributedDnRequiresExplicitNodeAndBindsItToTheCheckpointIdentity() {
        var config = config();
        config.source.expectedVersion = GaussDbCdcSource.CENTRALIZED_B_KERNEL;
        config.source.legacyNativeOptions(GaussDbCaptureOptions.PROPERTY, GaussDbCaptureOptions.class).profile = GaussDbCdcSource.DISTRIBUTED_DN_PROFILE;
        assertEquals("GAUSSDB_CDC_CONFIG_INVALID",
                assertThrows(IllegalArgumentException.class, config::validate).getMessage());

        config.source.legacyNativeOptions(GaussDbCaptureOptions.PROPERTY, GaussDbCaptureOptions.class).nodeName = "dn_6001";
        config.validate();
        String first = config.fingerprint();
        config.source.legacyNativeOptions(GaussDbCaptureOptions.PROPERTY, GaussDbCaptureOptions.class).nodeName = "dn_6002";
        config.validate();
        assertNotEquals(first, config.fingerprint());
    }

    @Test void centralizedBDecodesNullsJsonTinyintAndTimestampsAcrossInsertUpdateAndDelete() {
        var table = new TableSchema();
        table.id = "events";
        table.version = 1;
        addColumn(table, "id", TableSchema.Type.INT64, "20", false);
        addColumn(table, "deleted", TableSchema.Type.INT64, "5545", false);
        addColumn(table, "body", TableSchema.Type.JSON, "114", true);
        addColumn(table, "updated_at", TableSchema.Type.DATETIME, "1114", true);

        var id = new GaussDbSqlDecoding.Column("id", "bigint", "31");
        var before = List.of(id, new GaussDbSqlDecoding.Column("deleted", "tinyint", "0"),
                new GaussDbSqlDecoding.Column("body", "json", null),
                new GaussDbSqlDecoding.Column("updated_at", "timestamp without time zone", null));
        var after = List.of(id, new GaussDbSqlDecoding.Column("deleted", "tinyint", "1"),
                new GaussDbSqlDecoding.Column("body", "json", "null"),
                new GaussDbSqlDecoding.Column("updated_at", "timestamp without time zone", "2026-12-01 13:01:02.123456"));
        var changes = List.of(new GaussDbSqlDecoding.Change("sales.events", "INSERT", before, List.of()),
                new GaussDbSqlDecoding.Change("sales.events", "UPDATE", after, before),
                new GaussDbSqlDecoding.Change("sales.events", "DELETE", List.of(), after));
        var events = GaussDbCdcSource.projectChanges(new GaussDbSqlDecoding.Transaction("21", 0x20, changes),
                Map.of("sales.events", table), "commit", true);

        assertEquals(List.of(Change.Operation.INSERT, Change.Operation.UPDATE, Change.Operation.DELETE),
                events.stream().map(event -> event.operation).toList());
        assertEquals(List.of(Cell.value("31"), Cell.value("0"), Cell.value(null), Cell.value(null)), events.get(0).after);
        assertEquals(events.get(0).after, events.get(1).before);
        assertEquals(PgTextValues.value(table.columns.getLast(), "2026-12-01 13:01:02.123456"), events.get(1).after.getLast());
        assertEquals(Cell.value("null"), events.get(1).after.get(2));
        assertEquals(events.get(1).after, events.get(2).before);

        var malformed = new GaussDbSqlDecoding.Change("sales.events", "DELETE", List.of(), List.of(id));
        assertEquals("GAUSSDB_CDC_FULL_ROW_IMAGE_REQUIRED",
                assertThrows(IllegalStateException.class, () -> GaussDbCdcSource.projectChanges(tx(malformed),
                        Map.of("sales.events", table), "commit", true)).getMessage());
    }

    @Test void centralizedKeylessTablesNeedFullOldRowsAndASnapshotBaseline() {
        var config = config();
        assertEquals("GAUSSDB_CDC_PRIMARY_KEY_REQUIRED", assertThrows(GaussDbCdcSource.TableProfileFailure.class,
                () -> GaussDbCdcSource.requireKeylessBaseline(GaussDbLegacySource.captureSettings(config), "sales", "no_key", true, "f", false)).getMessage());

        config.source.legacyNativeOptions(GaussDbCaptureOptions.PROPERTY, GaussDbCaptureOptions.class).profile = GaussDbCdcSource.CENTRALIZED_B_PROFILE;
        assertEquals("GAUSSDB_CDC_KEYLESS_BASELINE_REQUIRED", assertThrows(GaussDbCdcSource.TableProfileFailure.class,
                () -> GaussDbCdcSource.requireKeylessBaseline(GaussDbLegacySource.captureSettings(config), "sales", "no_key", true, "d", false)).getMessage());

        config.targets.getFirst().syncMode = PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL;
        GaussDbCdcSource.requireKeylessBaseline(GaussDbLegacySource.captureSettings(config), "sales", "no_key", true, "d", false);
        GaussDbCdcSource.requireKeylessBaseline(GaussDbLegacySource.captureSettings(config), "sales", "no_key", false, "f", false);
        var failure = assertThrows(GaussDbCdcSource.TableProfileFailure.class,
                () -> GaussDbCdcSource.requireKeylessBaseline(GaussDbLegacySource.captureSettings(config), "sales", "no_key", false, "d", false));
        assertEquals("GAUSSDB_CDC_KEYLESS_FULL_IDENTITY_REQUIRED", failure.getMessage());
        assertEquals("sales.no_key", failure.table);
    }

    @Test void coordinatorAllowsKeylessAstoreOnlyWithFullOldRowsAndASnapshotBaseline() {
        var config = config();
        config.source.legacyNativeOptions(GaussDbCaptureOptions.PROPERTY, GaussDbCaptureOptions.class).profile = GaussDbCdcSource.DISTRIBUTED_CN_PROFILE;
        assertEquals("GAUSSDB_CDC_KEYLESS_BASELINE_REQUIRED", assertThrows(GaussDbCdcSource.TableProfileFailure.class,
                () -> GaussDbCdcSource.requireKeylessBaseline(GaussDbLegacySource.captureSettings(config), "irp_adapter", "databasechangelog", false, "f", false)).getMessage());

        config.targets.getFirst().syncMode = PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL;
        GaussDbCdcSource.requireKeylessBaseline(GaussDbLegacySource.captureSettings(config), "irp_adapter", "databasechangelog", false, "f", false);
        var failure = assertThrows(GaussDbCdcSource.TableProfileFailure.class,
                () -> GaussDbCdcSource.requireKeylessBaseline(GaussDbLegacySource.captureSettings(config), "irp_adapter", "databasechangelog", false, "d", false));
        assertEquals("GAUSSDB_CDC_KEYLESS_FULL_IDENTITY_REQUIRED", failure.getMessage());
        assertEquals("irp_adapter.databasechangelog", failure.table);
        assertEquals(new GaussDbCdcSource.RowIdentityEvidence("d", "Astore", false), failure.rowIdentity);
    }

    @Test void acceptingMissingReplicaIdentityAdmitsTheTableButStillRequiresUsableUpdateAndDeleteImages() throws Exception {
        var config = config();
        config.source.legacyNativeOptions(GaussDbCaptureOptions.PROPERTY, GaussDbCaptureOptions.class).profile = GaussDbCdcSource.DISTRIBUTED_CN_PROFILE;
        assertEquals("GAUSSDB_CDC_KEYLESS_BASELINE_REQUIRED", assertThrows(IllegalStateException.class,
                () -> GaussDbCdcSource.requireKeylessBaseline(GaussDbLegacySource.captureSettings(config), "app", "ledger", false, "d", true)).getMessage());
        config.targets.getFirst().syncMode = PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL;
        GaussDbCdcSource.requireKeylessBaseline(GaussDbLegacySource.captureSettings(config), "app", "ledger", false, "d", true);
        assertThrows(IllegalStateException.class,
                () -> GaussDbCdcSource.requireKeylessBaseline(GaussDbLegacySource.captureSettings(config), "app", "ledger", false, "n", true));

        var table = new TableSchema();
        table.id = "ledger";
        addColumn(table, "label", TableSchema.Type.STRING, "25", false);
        var tables = Map.of("app.ledger", table);
        var update = GaussDbTextDecoding.change("table app.ledger UPDATE: old-key: label[text]:'old' new-tuple: label[text]:'new'");
        var delete = GaussDbTextDecoding.change("table app.ledger DELETE: old-key: label[text]:'new'");
        var events = GaussDbCdcSource.projectChanges(
                new GaussDbSqlDecoding.Transaction("42", 32, List.of(update, delete)), tables, "commit",
                GaussDbCdcSource.TupleProfile.COORDINATOR);
        assertEquals(List.of(Change.Operation.UPDATE, Change.Operation.DELETE), events.stream().map(change -> change.operation).toList());
        var incomplete = new GaussDbSqlDecoding.Change("app.ledger", "DELETE", List.of(), List.of());
        assertEquals("GAUSSDB_CDC_FULL_ROW_IMAGE_REQUIRED", assertThrows(IllegalStateException.class,
                () -> GaussDbCdcSource.projectChanges(tx(incomplete), tables, "commit",
                        GaussDbCdcSource.TupleProfile.COORDINATOR)).getMessage());
    }

    @Test void keylessNativeUpdateAndDeleteKeepNullsAndRejectMissingOldColumnsBeforeAcknowledgement() throws Exception {
        var table = new TableSchema();
        table.id = "no_key";
        addColumn(table, "label", TableSchema.Type.STRING, "25", false);
        addColumn(table, "note", TableSchema.Type.STRING, "25", true);
        var tables = Map.of("sales.no_key", table);
        var update = GaussDbTextDecoding.change(
                "table sales.no_key UPDATE: old-key: note[text]:null label[text]:'before' new-tuple: label[text]:'after' note[text]:null");
        var delete = GaussDbTextDecoding.change("table sales.no_key DELETE: old-key: label[text]:'after' note[text]:null");
        var events = GaussDbCdcSource.projectChanges(
                new GaussDbSqlDecoding.Transaction("42", 0x20, List.of(update, delete)), tables, "commit", true);
        assertEquals(List.of(Cell.value("before"), Cell.value(null)), events.getFirst().before);
        assertEquals(List.of(Cell.value("after"), Cell.value(null)), events.getFirst().after);
        assertEquals(events.getFirst().after, events.getLast().before);

        var failure = assertThrows(IllegalStateException.class, () -> GaussDbSqlDecoding.apply(List.of(
                new GaussDbSqlDecoding.Frame("0/11", "42", "BEGIN XID: 42"),
                new GaussDbSqlDecoding.Frame("0/12", "42", "table sales.no_key DELETE: old-key: label[text]:'before'"),
                new GaussDbSqlDecoding.Frame("0/20", "42", "COMMIT XID: 42")), 16, 16, 10,
                transaction -> {
                    GaussDbCdcSource.projectChanges(transaction, tables, "commit", true);
                    throw new AssertionError("A partial old row cannot be persisted");
                },
                value -> { throw new AssertionError("A partial old row cannot acknowledge the source slot"); }));
        assertEquals("GAUSSDB_CDC_FULL_ROW_IMAGE_REQUIRED", failure.getMessage());
    }

    @Test void centralizedDefaultIdentityUsesOldPrimaryKeyAndCompleteNewTupleFromNativeText() throws Exception {
        var table = new TableSchema();
        table.id = "events";
        table.primaryKey.addAll(List.of("id", "region"));
        table.properties.put(TableSchema.GAUSSDB_DEFAULT_REPLICA_IDENTITY, "true");
        addColumn(table, "id", TableSchema.Type.INT64, "20", false);
        addColumn(table, "region", TableSchema.Type.INT64, "23", false);
        addColumn(table, "note", TableSchema.Type.STRING, "25", true);
        var tableMap = Map.of("sales.events", table);
        var changes = new java.util.ArrayList<Change>();
        long last = GaussDbSqlDecoding.apply(List.of(
                new GaussDbSqlDecoding.Frame("0/11", "42", "BEGIN XID: 42"),
                new GaussDbSqlDecoding.Frame("0/12", "42", """
                        table sales.events UPDATE: old-key: region[integer]:7 id[bigint]:31 new-tuple: id[bigint]:32 region[integer]:7 note[text]:'O''Reilly new-tuple: null'
                        """.strip()),
                new GaussDbSqlDecoding.Frame("0/13", "42", "table sales events DELETE: old-key: id[bigint]:32 region[integer]:7"),
                new GaussDbSqlDecoding.Frame("0/20", "42", "COMMIT XID: 42")), 16, 16, 10,
                transaction -> changes.addAll(GaussDbCdcSource.projectChanges(transaction, tableMap, "commit", true)),
                value -> value);
        assertEquals(32, last);
        assertEquals(List.of(Cell.value("31"), Cell.value("7"), Cell.missing()), changes.getFirst().before);
        assertEquals(List.of(Cell.value("32"), Cell.value("7"), Cell.value("O'Reilly new-tuple: null")), changes.getFirst().after);
        assertEquals(List.of(Cell.value("32"), Cell.value("7"), Cell.missing()), changes.getLast().before);
        var incomplete = GaussDbTextDecoding.change("table sales.events DELETE: old-key: id[bigint]:32");
        assertEquals("GAUSSDB_CDC_OLD_PRIMARY_KEY_MISSING",
                assertThrows(IllegalStateException.class, () -> GaussDbCdcSource.projectChanges(tx(incomplete),
                        tableMap, "commit", true)).getMessage());
        var missingAfter = GaussDbTextDecoding.change("table sales.events UPDATE: old-key: id[bigint]:31 region[integer]:7 new-tuple: id[bigint]:32 region[integer]:7");
        assertEquals("GAUSSDB_CDC_FULL_ROW_IMAGE_REQUIRED",
                assertThrows(IllegalStateException.class, () -> GaussDbCdcSource.projectChanges(tx(missingAfter),
                        tableMap, "commit", true)).getMessage());
        assertEquals("GAUSSDB_CDC_TEXT_TUPLE_INVALID", assertThrows(java.io.IOException.class,
                () -> GaussDbTextDecoding.change("table sales.events INSERT: note[text]:unchanged-toast-datum")).getMessage());
    }

    @Test void centralizedBProjectsWideImagesWithoutRelaxingDirectDn() throws Exception {
        var config = config();
        var options = config.source.legacyNativeOptions(GaussDbCaptureOptions.PROPERTY, GaussDbCaptureOptions.class);
        options.profile = GaussDbCdcSource.CENTRALIZED_B_PROFILE;
        var profile = GaussDbCdcSource.tupleProfile(GaussDbLegacySource.captureSettings(config).slot());
        assertEquals(GaussDbCdcSource.TupleProfile.CENTRALIZED_B, profile);
        var table = new TableSchema();
        table.id = "orders";
        table.database = "app";
        table.name = "orders";
        table.primaryKey.add("id");
        addColumn(table,"id",TableSchema.Type.INT64,"20",false);
        addColumn(table,"n",TableSchema.Type.DECIMAL,"1700",true);
        addColumn(table,"v",TableSchema.Type.STRING,"3969",true);
        addColumn(table,"c",TableSchema.Type.STRING,"90",true);
        addColumn(table,"b",TableSchema.Type.BYTES,"17",true);
        addColumn(table,"a",TableSchema.Type.STRING,"1009",true);
        table.columns.getLast().sourceType = io.github.rivomesh.cdc.GaussDbTextArray.SOURCE_TYPE;
        var catalog = Map.of("app.orders", table);
        String old = "id[bigint]:42 n[numeric]:123.200000 v[nvarchar2]:'中文' c[clob]:'a''b' b[bytea]:'\\xff00' a[text[]]:'[0:1]={NULL,ab}'";
        String next = old.replace("123.200000","-0.000001");
        var update = tx(GaussDbTextDecoding.change("table app.orders UPDATE: old-key: "+old+" new-tuple: "+next));
        var deletion = tx(GaussDbTextDecoding.change("table app.orders DELETE: old-key: "+next));
        var change = GaussDbCdcSource.projectChanges(update,catalog,"u",profile).getFirst();
        assertEquals("123.200000",change.before.get(1).value);
        assertEquals("-0.000001",change.after.get(1).value);
        assertEquals("/wA=",change.after.get(4).value);
        assertEquals("[0:1]={NULL,ab}",change.after.getLast().value);
        assertEquals(change.after,GaussDbCdcSource.projectChanges(deletion,catalog,"d",profile).getFirst().before);
        options.profile = GaussDbCdcSource.DISTRIBUTED_DN_PROFILE;
        var dn = GaussDbCdcSource.tupleProfile(GaussDbLegacySource.captureSettings(config).slot());
        assertEquals(GaussDbCdcSource.TupleProfile.NATIVE_SQL,dn);
        assertThrows(io.github.rivomesh.cdc.SourceColumnFailure.class,
                () -> GaussDbCdcSource.projectChanges(update,catalog,"u",dn));
        table.columns.getLast().sourceType = "1009";
        assertThrows(io.github.rivomesh.cdc.SourceColumnFailure.class,
                () -> GaussDbCdcSource.projectChanges(update,catalog,"u",profile));
    }

    @Test void coordinatorMapsWideTextAndNativeTextArraysWithCompleteNullImages() {
        var table=new TableSchema();
        table.id="orders";
        table.database="app";
        table.name="orders";
        addColumn(table,"id",TableSchema.Type.INT64,"20",false);
        addColumn(table,"label",TableSchema.Type.STRING,"3969",true);
        table.columns.getLast().sourceType="GAUSSDB_VARCHAR_CHARACTER_LENGTH";
        addColumn(table,"tags",TableSchema.Type.STRING,"1009",true);
        table.columns.getLast().sourceType=io.github.rivomesh.cdc.GaussDbTextArray.SOURCE_TYPE;
        String literal="[0:1]={NULL,\"NULL\"}";
        var row=new GaussDbSqlDecoding.Change("app.orders","INSERT",List.of(
                new GaussDbSqlDecoding.Column("id","bigint","42"),
                new GaussDbSqlDecoding.Column("label","nvarchar2",null),
                new GaussDbSqlDecoding.Column("tags","text[]",literal)),List.of());
        var catalog=Map.of("app.orders",table);
        var projected=GaussDbCdcSource.projectChanges(tx(row),catalog,"txn",GaussDbCdcSource.TupleProfile.COORDINATOR).getFirst();
        assertEquals(literal,projected.after.getLast().value);
        assertEquals(io.github.rivomesh.cdc.Cell.value(null),projected.after.get(1));
        var failure=assertThrows(io.github.rivomesh.cdc.SourceColumnFailure.class,
                () -> GaussDbCdcSource.projectChanges(tx(row),catalog,"txn",GaussDbCdcSource.TupleProfile.NATIVE_SQL));
        assertEquals("label",failure.detail().column());
        assertEquals("3969",failure.detail().oid());
        assertEquals("nvarchar2",failure.detail().decodedType());
    }

    private static void addColumn(TableSchema table, String name, TableSchema.Type type, String oid, boolean nullable) {
        var column = new TableSchema.Column();
        column.name = name;
        column.type = type;
        column.nullable = nullable;
        table.columns.add(column);
        table.properties.put("pg.oid." + name, oid);
    }

    private static GaussDbSqlDecoding.Transaction tx(GaussDbSqlDecoding.Change change) {
        return new GaussDbSqlDecoding.Transaction("21", 0x20, List.of(change));
    }

    private static PipelineConfig config() {
        var config = new PipelineConfig();
        config.pipelineId = "gauss-cdc-test";
        config.databases.add("sales");
        config.sourceTables.put("sales", List.of("orders"));
        config.source.type = "GAUSSDB";
        config.source.username = "capture";
        config.source.database = "sales_db";
        config.source.topology = "SINGLE";
        config.source.expectedVersion = "507.0.42";
        config.source.initializeStructuredSourceOptions("postgresql");
        config.source.structuredSourceOptions("postgresql").put("url", "jdbc:postgresql://gauss.example:5432/sales_db");
        config.source.setLegacyNativeOptions(GaussDbCaptureOptions.PROPERTY, new GaussDbCaptureOptions());
        config.source.legacyNativeOptions(GaussDbCaptureOptions.PROPERTY, GaussDbCaptureOptions.class).profile = GaussDbCdcSource.PROFILE;
        config.source.legacyNativeOptions(GaussDbCaptureOptions.PROPERTY, GaussDbCaptureOptions.class).slot = "test_slot";
        config.source.legacyNativeOptions(GaussDbCaptureOptions.PROPERTY, GaussDbCaptureOptions.class).startLsn = "0/10";
        var target = new PipelineConfig.Target();
        target.id = "redis";
        target.setProductId("REDIS_STREAMS");
        target.url = "redis://redis.example:6379";
        target.syncMode = PipelineConfig.SyncMode.INCREMENTAL_ONLY;
        target.messaging = new PipelineConfig.Messaging();
        target.messaging.stream = "orders";
        target.mappings.put("sales", "sales");
        config.targets.add(target);
        return config;
    }
}
