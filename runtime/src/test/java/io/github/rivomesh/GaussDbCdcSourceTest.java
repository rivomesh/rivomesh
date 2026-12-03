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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class GaussDbCdcSourceTest {
    @Test void optInProfileBindsSlotAndStartToTheTaskFingerprint() {
        var config = config();
        config.validate();
        String fingerprint = config.fingerprint();
        config.source.gaussdbCdc.slot = "different_slot";
        assertNotEquals(fingerprint, config.fingerprint());
        config.source.gaussdbCdc.startLsn = "0/0";
        assertEquals("GAUSSDB_CDC_START_LSN_INVALID",
                assertThrows(IllegalArgumentException.class, config::validate).getMessage());
    }

    @Test void rejectsDatabaseSinksAndSnapshotModesForExperimentalCapture() {
        var config = config();
        config.targets.getFirst().syncMode = PipelineConfig.SyncMode.SNAPSHOT_ONLY;
        assertEquals("GAUSSDB_CDC_REQUIRES_INCREMENTAL_MESSAGE_TARGETS",
                assertThrows(IllegalArgumentException.class, config::validate).getMessage());
        config.targets.getFirst().syncMode = PipelineConfig.SyncMode.INCREMENTAL_ONLY;
        config.targets.getFirst().product = TargetProduct.POSTGRESQL;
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

    @Test void centralizedBRequiresTheObservedKernelAndAnExistingPostgresTarget() {
        var config = config();
        config.source.gaussdbCdc.profile = GaussDbCdcSource.CENTRALIZED_B_PROFILE;
        config.source.expectedVersion = GaussDbCdcSource.CENTRALIZED_B_KERNEL;
        var target = config.targets.getFirst();
        target.product = TargetProduct.POSTGRESQL;
        target.url = "jdbc:postgresql://pg.example:5432/sales_pg";
        target.username = "writer";
        target.messaging = null;
        assertEquals("GAUSSDB_CDC_REQUIRES_EXISTING_POSTGRES_TARGET",
                assertThrows(IllegalArgumentException.class, config::validate).getMessage());

        target.businessStructurePolicy = PipelineConfig.BusinessStructurePolicy.USE_EXISTING;
        config.validate();
        assertTrue(config.gaussDbPostgresHistoricalStart());
        assertTrue(config.journalSettings().incrementalOnlyTargets.isEmpty());
        target.syncMode = PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL;
        target.businessStructurePolicy = PipelineConfig.BusinessStructurePolicy.CREATE_IF_MISSING;
        config.validate();
        assertTrue(config.gaussDbFullAndIncremental());
        assertTrue(config.automaticGaussDdl());
        String fingerprint = config.fingerprint();
        config.gaussDdlPolicy = PipelineConfig.GaussDdlPolicy.REVIEW;
        config.validate();
        assertFalse(config.automaticGaussDdl());
        assertEquals(fingerprint,config.fingerprint());
        config.gaussDdlPolicy = PipelineConfig.GaussDdlPolicy.AUTO;
        assertTrue(config.automaticGaussDdl());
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
        var options = config.source.gaussdbCdc;
        options.profile = GaussDbCdcSource.DISTRIBUTED_CN_PROFILE;
        options.startLsn = null;
        options.startCsn = "2014";
        config.source.postgresql.url = "jdbc:postgresql://cn1:8000,cn2:8000,cn3:8000/sales?sslmode=verify-full";
        var coordinator = GaussDbCnSlots.coordinatorUrl(config.source.postgresql.url);
        assertEquals("jdbc:postgresql://cn1:8000/sales?sslmode=verify-full", coordinator);
        assertEquals("jdbc:postgresql://cn1:8001/sales?sslmode=verify-full",
                GaussDbCnSlots.replicationUrl(coordinator, null));
        var target = config.targets.getFirst();
        target.product = TargetProduct.POSTGRESQL;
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
        assertTrue(config.gaussDbFullAndIncremental());
        options.startCsn = "0/7DE";
        assertEquals("GAUSSDB_CDC_CSN_INVALID", assertThrows(IllegalArgumentException.class, config::validate).getMessage());
    }

    @Test void distributedDnRequiresExplicitNodeAndBindsItToTheCheckpointIdentity() {
        var config = config();
        config.source.expectedVersion = GaussDbCdcSource.CENTRALIZED_B_KERNEL;
        config.source.gaussdbCdc.profile = GaussDbCdcSource.DISTRIBUTED_DN_PROFILE;
        assertEquals("GAUSSDB_CDC_CONFIG_INVALID",
                assertThrows(IllegalArgumentException.class, config::validate).getMessage());

        config.source.gaussdbCdc.nodeName = "dn_6001";
        config.validate();
        String first = config.fingerprint();
        config.source.gaussdbCdc.nodeName = "dn_6002";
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
        assertEquals(PgOutput.value(table.columns.getLast(), "2026-12-01 13:01:02.123456"), events.get(1).after.getLast());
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
                () -> GaussDbCdcSource.requireKeylessBaseline(config, "sales", "no_key", true, "f")).getMessage());

        config.source.gaussdbCdc.profile = GaussDbCdcSource.CENTRALIZED_B_PROFILE;
        assertEquals("GAUSSDB_CDC_KEYLESS_BASELINE_REQUIRED", assertThrows(GaussDbCdcSource.TableProfileFailure.class,
                () -> GaussDbCdcSource.requireKeylessBaseline(config, "sales", "no_key", true, "d")).getMessage());

        config.targets.getFirst().syncMode = PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL;
        GaussDbCdcSource.requireKeylessBaseline(config, "sales", "no_key", true, "d");
        GaussDbCdcSource.requireKeylessBaseline(config, "sales", "no_key", false, "f");
        var failure = assertThrows(GaussDbCdcSource.TableProfileFailure.class,
                () -> GaussDbCdcSource.requireKeylessBaseline(config, "sales", "no_key", false, "d"));
        assertEquals("GAUSSDB_CDC_KEYLESS_FULL_IDENTITY_REQUIRED", failure.getMessage());
        assertEquals("sales.no_key", failure.table);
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
        config.source.postgresql = new Config.PostgresqlSource();
        config.source.postgresql.url = "jdbc:postgresql://gauss.example:5432/sales_db";
        config.source.gaussdbCdc = new Config.GaussDbCdc();
        config.source.gaussdbCdc.profile = GaussDbCdcSource.PROFILE;
        config.source.gaussdbCdc.slot = "test_slot";
        config.source.gaussdbCdc.startLsn = "0/10";
        var target = new PipelineConfig.Target();
        target.id = "redis";
        target.product = TargetProduct.REDIS_STREAMS;
        target.url = "redis://redis.example:6379";
        target.syncMode = PipelineConfig.SyncMode.INCREMENTAL_ONLY;
        target.messaging = new PipelineConfig.Messaging();
        target.messaging.stream = "orders";
        target.mappings.put("sales", "sales");
        config.targets.add(target);
        return config;
    }
}
