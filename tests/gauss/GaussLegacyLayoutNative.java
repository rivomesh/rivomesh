package io.github.rivomesh.cdc;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.SourcePosition;

import java.nio.file.Path;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Seed with the previous Worker, then validate a candidate against that exact native state. */
public class GaussLegacyLayoutNative {
    private static final String UUID = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
    private static final String GENERATION = "legacy-gauss-native-generation";

    private static String legacyDriver() throws ReflectiveOperationException {
        // Older executables gave the same driver lookup package visibility.
        var method = PipelineConfig.class.getDeclaredMethod("driver", TargetProduct.class);
        method.setAccessible(true);
        return (String) method.invoke(null, legacyProduct());
    }

    private static TargetProduct legacyProduct() {
        try {
            return (TargetProduct) TargetProduct.class.getMethod("fromName", String.class).invoke(null, "GAUSS");
        } catch (NoSuchMethodException historicalRuntime) {
            return TargetProduct.valueOf("GAUSS");
        } catch (ReflectiveOperationException incompatibleRuntime) {
            throw new IllegalStateException(incompatibleRuntime);
        }
    }

    public static void main(String[] arguments) throws Exception {
        var legacy = config(arguments, "legacy");
        var current = config(arguments, "current");
        String driver = "POSTGRESQL".equals(arguments[4]) ? "org.postgresql.Driver" : legacyDriver();
        var settings = settings(legacy, driver);
        var table = table();
        try (var db = connect(settings)) {
            if ("seed".equals(arguments[0])) {
                prepareFirst(legacy, table, driver);
                require(!objects(db, "legacy").isEmpty(), "legacy native objects are missing");
                require("rm3_sink_job".equals(only(db, "SELECT relname FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n"
                        + " ON n.oid=c.relnamespace WHERE n.nspname='legacy_meta' AND c.relname='rm3_sink_job'")), "expected previous writer naming");
                System.out.println("LEGACY_SEEDED " + Codec.encode(objects(db, "legacy")));
                return;
            }
            var layout = GaussLegacyTargetLayout.select(db, receiptLayoutSettings(settings));
            require(layout.engine().name().equals(arguments[4]), "native engine classification " + layout.engine());
            require(layout.naming() == GaussLegacyTargetLayout.Naming.LEGACY, "coherent legacy layout admitted");
            if (layout.engine() == GaussLegacyTargetLayout.Engine.POSTGRESQL) {
                rejects("GAUSSDB_TARGET_ENGINE_MISMATCH", () -> GaussTargetProfile.requireWritable(db, "GAUSSDB"));
            } else {
                var nativeProfile = GaussTargetProfile.requireWritable(db, "GAUSSDB");
                require("STANDALONE".equals(nativeProfile.get("topology")), "qualified Developer B instance");
                require("B".equals(nativeProfile.get("compatibility")), "Developer B compatibility mode");
            }
            var originalObjects = objects(db, "legacy");
            var previous = only(db, "SELECT snapshot_id FROM legacy_meta.rm3_sink_table");
            var priorHash = only(db, "SELECT transaction_hash FROM legacy_meta.rm3_sink_job");
            refusalCases(db, settings, layout);
            LocalJournalNamespaceMigration.migrateManaged(legacy, "fixture-journal-layout", () -> {});
            resume(legacy, table, previous, priorHash, driver);
            require(originalObjects.equals(objects(db, "legacy")), "same native objects after legacy continuation");
            require(valueRows(db, "legacy").equals(List.of(1, 2, 3)), "legacy continuation must have all three rows exactly once");
            require("2".equals(only(db, "SELECT stream_seq FROM legacy_meta.rm3_sink_job")), "legacy native checkpoint advances once");

            var empty = GaussLegacyTargetLayout.select(db, receiptLayoutSettings(settings(current, driver)));
            require(empty.naming() == GaussLegacyTargetLayout.Naming.CURRENT && empty.relations().isEmpty(), "fresh canonical inventory");
            prepareFirst(current, table, driver);
            var initialized = GaussLegacyTargetLayout.require(db, receiptLayoutSettings(settings(current, driver)), empty);
            require(initialized.relations().size() == 3, "safe current bootstrap remembers all native identities");
            var currentObjects = objects(db, "current");
            var currentSnapshot = only(db, "SELECT snapshot_id FROM current_meta.rm_sink_table");
            var currentHash = only(db, "SELECT transaction_hash FROM current_meta.rm_sink_job");
            resume(current, table, currentSnapshot, currentHash, driver);
            require(currentObjects.equals(objects(db, "current")), "same native objects after canonical continuation");
            require(valueRows(db, "current").equals(List.of(1, 2, 3)), "canonical continuation must have all three rows exactly once");
            require("2".equals(only(db, "SELECT stream_seq FROM current_meta.rm_sink_job")), "canonical native checkpoint advances once");
            orphanCases(db, settings(current, driver));
            System.out.println("REPORT " + Codec.encode(Map.of("status", "PASS", "engine", layout.engine().name(),
                    "legacyObjects", originalObjects, "currentObjects", currentObjects, "beforeSequence", 1, "afterSequence", 2,
                    "mixedInventoryBlocked", true, "knownOwnershipIdDriftBlocked", true, "originalSnapshotsRetained", true,
                    "canonicalOrphanBlocked", true)));
        }
    }

    private static void orphanCases(Connection db, JdbcSink.Settings settings) throws Exception {
        db.setAutoCommit(false);
        try (var sql = db.createStatement()) {
            sql.execute("DELETE FROM current_meta.rm_sink_job");
            rejects("GAUSS_LEGACY_TARGET_LAYOUT_INCOMPLETE", () -> GaussLegacyTargetLayout.select(db, receiptLayoutSettings(settings)));
            sql.execute("DELETE FROM current_meta.rm_sink_table");
            rejects("GAUSS_LEGACY_TARGET_LAYOUT_INCOMPLETE", () -> GaussLegacyTargetLayout.select(db, receiptLayoutSettings(settings)));
            settings.id = "distinct-subscription";
            require(GaussLegacyTargetLayout.select(db, receiptLayoutSettings(settings)).naming() == GaussLegacyTargetLayout.Naming.CURRENT,
                    "an unrelated task can use existing canonical tables");
        } finally {
            db.rollback();
            db.setAutoCommit(true);
        }
    }

    private static GaussLegacyTargetLayout.Settings receiptLayoutSettings(JdbcSink.Settings settings) {
        return new GaussLegacyTargetLayout.Settings(settings.productId(), settings.metadataSchema,
                settings.routing().namespaces(), settings.pipelineId, settings.id, settings.fingerprint, settings.generation);
    }

    private static void refusalCases(Connection db, JdbcSink.Settings settings, GaussLegacyTargetLayout.Selection layout) throws Exception {
        settings.generation = "incorrect-generation";
        rejects("GAUSS_LEGACY_TARGET_IDENTITY_REQUIRED", () -> GaussLegacyTargetLayout.select(db, receiptLayoutSettings(settings)));
        settings.generation = GENERATION;
        String original = settings.id;
        settings.id = "new-subscription-on-legacy";
        rejects("GAUSS_LEGACY_TARGET_IDENTITY_REQUIRED", () -> GaussLegacyTargetLayout.select(db, receiptLayoutSettings(settings)));
        settings.id = original;

        db.setAutoCommit(false);
        try (var sql = db.createStatement()) {
            sql.execute("CREATE TABLE legacy_meta.rm_sink_job (id INT PRIMARY KEY)");
            rejects("GAUSS_LEGACY_TARGET_LAYOUT_MIXED", () -> GaussLegacyTargetLayout.select(db, receiptLayoutSettings(settings)));
            db.rollback();
            sql.execute("DELETE FROM legacy_data._rivomesh_owner_v3");
            rejects("GAUSS_LEGACY_TARGET_LAYOUT_INCOMPLETE", () -> GaussLegacyTargetLayout.select(db, receiptLayoutSettings(settings)));
            db.rollback();
            sql.execute("ALTER TABLE legacy_data._rivomesh_owner_v3 RENAME TO owner_backup");
            sql.execute("CREATE TABLE legacy_data._rivomesh_owner_v3(table_name VARCHAR(128) PRIMARY KEY)");
            rejects("GAUSS_LEGACY_TARGET_LAYOUT_CHANGED", () -> GaussLegacyTargetLayout.requireOwnership(db, "legacy_data", layout));
        } finally {
            db.rollback();
            db.setAutoCommit(true);
        }
    }

    private static PipelineConfig config(String[] arguments, String profile) throws Exception {
        var config = new PipelineConfig();
        config.pipelineId = "gauss-alias-" + profile;
        config.source.clusterId = "alias-fixture-source";
        config.source.username = "capture-fixture";
        config.databases.add("origin");
        config.journal.path = Path.of(arguments[3], profile).toString();
        // The fixture changes the target receipt layout independently of historical journal defaults.
        config.journal.namespace = "sync_log";
        var output = new PipelineConfig.Target();
        output.id = "gauss";
        output.product = legacyProduct();
        output.url = arguments[1];
        output.username = arguments[2];
        output.password = System.getenv("RIVO_GAUSS_LAYOUT_PASSWORD");
        output.metadataSchema = profile + "_meta";
        output.mappings.put("origin", profile + "_data");
        config.targets.add(output);
        config.validate();
        return config;
    }

    private static JdbcSink.Settings settings(PipelineConfig config, String driver) {
        var settings = config.targetSettings(config.targets.getFirst(), GENERATION);
        settings.driver = driver;
        return settings;
    }

    private static Connection connect(JdbcSink.Settings settings) throws Exception {
        return JdbcConnections.open(settings.driver, settings.url, settings.username, settings.password);
    }

    private static void prepareFirst(PipelineConfig config, TableSchema table, String driver) throws Exception {
        try (var journal = new JdbcJournal(config.journalSettings()); var sink = new JdbcSink(settings(config, driver))) {
            journal.initialize(config.fingerprint(), GENERATION, config.subscribers());
            var lease = journal.claim("fixture-initial-worker", 30000);
            journal.saveSchema(lease, table);
            journal.baseline(lease, position(1));
            var snapshot = journal.beginSnapshot(lease, "source", table, position(1));
            journal.appendSnapshot(lease, snapshot, 0, List.of(List.of(Cell.value("1"))));
            journal.finishSnapshot(lease, snapshot);
            snapshot = journal.snapshot("source", table.id);
            while (!journal.seedIdentities(lease, table, snapshot)) { }
            prepare(journal, lease, sink, table, snapshot);
            var first = transaction(table, 2);
            require(journal.append(lease, first) == 1, "initial log sequence");
            sink.apply(lease.epoch, 1, TransactionProjection.project(first, ignored -> table, sink::includes));
            require(sink.checkpoint().sequence == 1 && journal.subscriptions().getFirst().acknowledged == 0,
                    "fixture cuts after target commit before journal acknowledgement");
            journal.release(lease);
        }
    }

    private static void resume(PipelineConfig config, TableSchema table, String expectedSnapshot, String expectedHash,
                               String driver) throws Exception {
        try (var journal = new JdbcJournal(config.existingJournalSettings()); var sink = JdbcSink.existing(settings(config, driver))) {
            var lease = journal.claim("fixture-reopened-worker", 30000);
            var snapshot = journal.snapshot("source", table.id);
            require(expectedSnapshot.equals(snapshot.snapshotId), "expected same source snapshot after restart");
            require(sink.checkpoint().sequence == 1 && expectedHash.equals(sink.checkpoint().transactionHash), "expected original receipt");
            prepare(journal, lease, sink, table, snapshot);
            require(journal.append(lease, transaction(table, 3)) == 2, "next log sequence");
            var dispatcher = new FanoutDispatcher(journal, lease, List.of(sink), Map.of(table.id, table), record -> record.transaction);
            require(dispatcher.drain(10) == 2 && journal.subscriptions().getFirst().acknowledged == 2
                    && sink.checkpoint().sequence == 2, "existing receipt reconciles before the next commit");
            journal.release(lease);
        }
    }

    private static void prepare(JdbcJournal journal, Journal.Lease lease, JdbcSink sink, TableSchema table,
                                Journal.SnapshotState snapshot) throws Exception {
        SnapshotDispatcher.prepare(journal, lease, sink, List.of(table), Map.of(table.id, snapshot), () -> {}, new SubscriberFailure());
    }

    private static TableSchema table() {
        var table = new TableSchema();
        table.database = "origin";
        table.name = "items";
        table.sourceEngine = "InnoDB";
        table.id = TableSchema.identity(table.database, "", table.name);
        var id = new TableSchema.Column();
        id.name = "id";
        id.type = TableSchema.Type.INT64;
        id.nullable = false;
        table.columns.add(id);
        table.primaryKey.add(id.name);
        return table;
    }

    private static SourcePosition position(int row) {
        return new SourcePosition(1, "MYSQL", "alias-fixture-source", Map.of("gtid", UUID + ":1-" + row));
    }

    private static SourceTransaction transaction(TableSchema table, int row) {
        var tx = new SourceTransaction();
        tx.id = UUID + ":" + row;
        tx.streamGeneration = GENERATION;
        tx.position = position(row);
        var change = new Change();
        change.eventId = tx.id + ":0";
        change.tableId = table.id;
        change.operation = Change.Operation.INSERT;
        change.after = List.of(Cell.value(Integer.toString(row)));
        tx.changes = List.of(change);
        return tx;
    }

    private static List<Integer> valueRows(Connection db, String profile) throws Exception {
        var result = new ArrayList<Integer>();
        try (var sql = db.createStatement(); var rows = sql.executeQuery("SELECT id FROM " + profile + "_data.items ORDER BY id")) {
            while (rows.next()) result.add(rows.getInt(1));
        }
        return result;
    }

    private static Map<String,Long> objects(Connection db, String profile) throws Exception {
        var result = new java.util.TreeMap<String,Long>();
        try (var sql = db.createStatement(); var rows = sql.executeQuery("SELECT n.nspname,c.relname,c.oid FROM pg_catalog.pg_class c"
                + " JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE c.relkind='r'"
                + " AND n.nspname IN ('" + profile + "_meta','" + profile + "_data')")) {
            while (rows.next()) result.put(rows.getString(1) + "." + rows.getString(2), rows.getLong(3));
        }
        return result;
    }

    private static String only(Connection db, String query) throws Exception {
        try (var sql = db.createStatement(); var rows = sql.executeQuery(query)) {
            require(rows.next(), "expected one row");
            String value = rows.getString(1);
            require(!rows.next(), "expected one row");
            return value;
        }
    }

    @FunctionalInterface private interface Checked { void run() throws Exception; }

    private static void rejects(String code, Checked checked) throws Exception {
        try { checked.run(); }
        catch (IllegalStateException failure) {
            if (code.equals(failure.getMessage())) return;
            throw failure;
        }
        throw new AssertionError("Expected " + code);
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }
}
