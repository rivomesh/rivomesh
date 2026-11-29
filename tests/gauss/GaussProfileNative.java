import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.Change;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.FanoutDispatcher;
import io.github.rivomesh.cdc.GaussTargetProfile;
import io.github.rivomesh.cdc.JdbcJournal;
import io.github.rivomesh.cdc.JdbcSink;
import io.github.rivomesh.cdc.Journal;
import io.github.rivomesh.cdc.SnapshotDispatcher;
import io.github.rivomesh.cdc.SourceTransaction;
import io.github.rivomesh.cdc.SubscriberFailure;
import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.cdc.TargetProduct;
import io.github.rivomesh.cdc.TransactionProjection;

import java.nio.file.Path;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** Run against a disposable openGauss database with a fresh local journal directory. */
class GaussProfileNative {
    private static final String SOURCE_UUID = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
    private static final String GENERATION = "gauss-profile-fixture";

    public static void main(String[] arguments) throws Exception {
        var config = new PipelineConfig();
        config.pipelineId = "gauss-profile";
        config.source.clusterId = "fixture-source";
        config.source.username = "fixture-reader";
        config.databases.add("origin");
        config.journal.path = Path.of(arguments[2]).toAbsolutePath().toString();
        var target = new PipelineConfig.Target();
        target.id = "gauss";
        target.product = TargetProduct.GAUSS;
        target.url = arguments[0];
        target.username = arguments[1];
        target.password = System.getenv("RM_GAUSS_PROFILE_PASSWORD");
        target.metadataSchema = "profile_control";
        target.mappings.put("origin", "profile_data");
        config.targets.add(target);
        config.validate();
        String fingerprint = config.fingerprint();
        var legacy = config.targetSettings(target, GENERATION);

        try (var database = JdbcConnections.open(legacy.driver, legacy.url, legacy.username, legacy.password)) {
            var identity = GaussTargetProfile.check(database, TargetProduct.OPENGAUSS);
            require("OPENGAUSS".equals(identity.get("engine")), "Expected openGauss identity");
            try {
                GaussTargetProfile.check(database, TargetProduct.GAUSSDB);
                throw new AssertionError("GaussDB accepted an openGauss server");
            } catch (IllegalStateException expected) {
                require("GAUSSDB_TARGET_ENGINE_MISMATCH".equals(expected.getMessage()), "Expected GaussDB mismatch");
            }
            System.out.println("identity=" + Codec.encode(identity));

            var table = table();
            var changes = Map.of(table.id, table);
            String snapshotId;
            String commit;
            long oldEpoch;
            Map<String, Long> objects;
            try (var journal = new JdbcJournal(config.journalSettings()); var sink = new JdbcSink(legacy)) {
                journal.initialize(fingerprint, GENERATION, config.subscribers());
                var lease = journal.claim("legacy-worker", 30000);
                oldEpoch = lease.epoch;
                journal.saveSchema(lease, table);
                journal.baseline(lease, position(1));
                var snapshot = journal.beginSnapshot(lease, "source", table, position(1));
                journal.appendSnapshot(lease, snapshot, 0, List.of(List.of(Cell.value("1"))));
                journal.finishSnapshot(lease, snapshot);
                snapshot = journal.snapshot("source", table.id);
                snapshotId = snapshot.snapshotId;
                prepare(journal, lease, sink, table, snapshot);
                var transaction = insert(table, 2);
                require(journal.append(lease, transaction) == 1, "Legacy transaction sequence");
                sink.apply(lease.epoch, 1, TransactionProjection.project(transaction, ignored -> table, sink::includes));
                var accepted = sink.checkpoint();
                require(accepted.sequence == 1 && journal.subscriptions().getFirst().acknowledged == 0,
                        "Expected a committed target receipt before journal acknowledgement");
                commit = accepted.transactionHash;
                objects = objects(database);
                require(objects.size() == 4, "Expected one business table and three native control tables");
                journal.release(lease);
            }

            target.product = TargetProduct.OPENGAUSS;
            config.validate();
            require(fingerprint.equals(config.fingerprint()), "Fingerprints must match across the product change");
            var explicit = config.targetSettings(target, GENERATION);
            try (var journal = new JdbcJournal(config.existingJournalSettings()); var sink = JdbcSink.existing(explicit)) {
                journal.verifyIdentity(config.fingerprint(), config.subscribers());
                var lease = journal.claim("explicit-worker", 30000);
                require(lease.epoch > oldEpoch && GENERATION.equals(journal.status().get("generation")),
                        "Expected original journal generation and a fresh lease");
                var accepted = sink.checkpoint();
                require(accepted.sequence == 1 && commit.equals(accepted.transactionHash), "Original native receipt changed");
                var snapshot = journal.snapshot("source", table.id);
                require(snapshotId.equals(snapshot.snapshotId), "Original journal snapshot changed");
                prepare(journal, lease, sink, table, snapshot);
                require(journal.append(lease, insert(table, 3)) == 2, "Next transaction sequence");
                var dispatcher = new FanoutDispatcher(journal, lease, List.of(sink), changes, record -> record.transaction);
                require(dispatcher.drain(10) == 2, "Expected reconciliation and one new commit");
                require(journal.subscriptions().getFirst().acknowledged == 2 && sink.checkpoint().sequence == 2,
                        "Target and journal did not advance together");
                journal.release(lease);
            }

            try (var sink = JdbcSink.existing(legacy)) {
                require(sink.checkpoint().sequence == 2, "Legacy reader must see the continued checkpoint");
            }
            require(objects.equals(objects(database)), "Physical relations changed across the profile switch");
            try (var query = database.createStatement(); var rows = query.executeQuery("SELECT id FROM profile_data.items ORDER BY id")) {
                List<Integer> ids = new ArrayList<>();
                while (rows.next()) ids.add(rows.getInt(1));
                require(ids.equals(List.of(1, 2, 3)), "Duplicate or missing rows after recovery");
            }
            try (var query = database.createStatement();
                 var rows = query.executeQuery("SELECT snapshot_id,snapshot_state FROM profile_control.rm_sink_table")) {
                require(rows.next() && snapshotId.equals(rows.getString(1)) && "COMPLETE".equals(rows.getString(2)),
                        "Native snapshot changed across the profile switch");
            }
            System.out.println("recovery=" + Codec.encode(Map.of("fingerprint", fingerprint, "snapshotId", snapshotId,
                    "relations", objects, "firstReceipt", commit, "sequenceBefore", 1, "sequenceAfter", 2)));
        }
    }

    private static void prepare(Journal journal, Journal.Lease lease, JdbcSink sink, TableSchema table,
                                Journal.SnapshotState snapshot) throws Exception {
        SnapshotDispatcher.prepare(journal, lease, sink, List.of(table), Map.of(table.id, snapshot), () -> {},
                new SubscriberFailure());
    }

    private static TableSchema table() {
        var table = new TableSchema();
        table.database = "origin";
        table.name = "items";
        table.id = TableSchema.identity(table.database, "", table.name);
        table.primaryKey.add("id");
        var column = new TableSchema.Column();
        column.name = "id";
        column.type = TableSchema.Type.INT64;
        column.nullable = false;
        table.columns.add(column);
        return table;
    }

    private static SourcePosition position(int ordinal) {
        return new SourcePosition(1, "MYSQL", "fixture-source",
                Map.of("gtidSet", SOURCE_UUID + (ordinal == 1 ? ":1" : ":1-" + ordinal)));
    }

    private static SourceTransaction insert(TableSchema table, int ordinal) {
        var transaction = new SourceTransaction();
        transaction.id = SOURCE_UUID + ":" + ordinal;
        transaction.streamGeneration = GENERATION;
        transaction.position = position(ordinal);
        var change = new Change();
        change.eventId = transaction.id + ":0";
        change.tableId = table.id;
        change.operation = Change.Operation.INSERT;
        change.after = List.of(Cell.value(Integer.toString(ordinal)));
        transaction.changes.add(change);
        return transaction;
    }

    private static Map<String, Long> objects(Connection database) throws Exception {
        try (var query = database.createStatement(); var rows = query.executeQuery("""
                SELECT n.nspname || '.' || c.relname, c.oid FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname IN ('profile_data','profile_control') AND c.relkind='r'
                """)) {
            var result = new TreeMap<String, Long>();
            while (rows.next()) result.put(rows.getString(1), rows.getLong(2));
            return result;
        }
    }

    private static void require(boolean condition, String detail) {
        if (!condition) throw new AssertionError(detail);
    }
}
