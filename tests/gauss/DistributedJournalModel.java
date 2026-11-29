package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.SourcePosition;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Product migration against ordinary PostgreSQL relations, with separate hash-layout checks. */
public final class DistributedJournalModel {
    private static final String ORIGINAL = "rm3_";
    private static final String CURRENT = "rm_";

    private DistributedJournalModel() {}

    public static void main(String[] args) throws Exception {
        var primary = PipelineConfig.load(Path.of(args[0]));
        var peer = PipelineConfig.load(Path.of(args[1]));
        String primaryGeneration = UUID.randomUUID().toString(), peerGeneration = UUID.randomUUID().toString();
        try (var first = new JdbcJournal(primary.journalSettings());
             var second = new JdbcJournal(peer.journalSettings()); var observe = first.connect()) {
            seed(first, primary, primaryGeneration);
            seed(second, peer, peerGeneration);
            List<String> tables = query(observe, catalog("c.relname", "c.relkind='r' AND left(c.relname,3)='rm_'"));
            HashModel model = verifyHashModel(observe, tables);
            execute(observe, "CREATE VIEW sync_log.observed_cut AS SELECT pipeline_id,generation,captured FROM sync_log.rm_job");
            Witness original = witness(observe, tables, CURRENT);
            makeLegacy(observe);
            check(original.equals(witness(observe, tables, ORIGINAL)), "Legacy setup changed object identity or data");
            expect("JOURNAL_OBJECT_NAMES_MIGRATION_REQUIRED", () -> {
                try (var journal = new JdbcJournal(primary.existingJournalSettings())) {
                    journal.verifyIdentity(primary.fingerprint(), primary.subscribers());
                }
            });
            expect("POSTGRES_JOURNAL_MIGRATION_SHARED_NAMESPACE",
                    () -> PostgresJournalObjectMigration.migrate(primary, null, false));

            try (var blocker = first.connect()) {
                blocker.setAutoCommit(false);
                execute(blocker, "LOCK TABLE sync_log.rm3_log IN ACCESS SHARE MODE");
                expect("POSTGRES_JOURNAL_MIGRATION_STOP_WORKER_REQUIRED",
                        () -> PostgresJournalObjectMigration.migrate(primary, null, true));
                blocker.rollback();
            }
            execute(observe, "CREATE VIEW sync_log.rm_identity_hash AS SELECT 1 AS blocker");
            expect("POSTGRES_JOURNAL_MIGRATION_NAME_COLLISION",
                    () -> PostgresJournalObjectMigration.migrate(primary, null, true));
            execute(observe, "DROP VIEW sync_log.rm_identity_hash");
            check(original.equals(witness(observe, tables, ORIGINAL)), "A late index collision changed the journal");

            var result = PostgresJournalObjectMigration.migrate(primary, null, true);
            check(CURRENT.equals(result.prefix()) && primaryGeneration.equals(result.generation())
                    && result.lastSequence() == 2 && result.normalizedSequence() == 2
                    && result.acknowledgments().equals(Map.of("pg", 1L)) && result.affectedTasks() == 2,
                    "Unexpected shared migration receipt");
            check(original.equals(witness(observe, tables, CURRENT)), "Current layout changed cut or objects");
            var reverted = PostgresJournalObjectMigration.migrate(primary, result.checkpointSha256(), true);
            check(ORIGINAL.equals(reverted.prefix()) && original.equals(witness(observe, tables, ORIGINAL)),
                    "Rollback changed the original cut or catalog");
            check(result.equals(PostgresJournalObjectMigration.migrate(primary, null, true))
                    && original.equals(witness(observe, tables, CURRENT)), "Reapplying the same cut changed the proof");

            consumeOriginalCut(peer, peerGeneration);
            check(first.subscriptions().getFirst().acknowledged == 1, "Peer progress changed the primary task");
            expect("POSTGRES_JOURNAL_MIGRATION_CHECKPOINT_CHANGED",
                    () -> PostgresJournalObjectMigration.migrate(primary, result.checkpointSha256(), true));
            consumeOriginalCut(primary, primaryGeneration);
            check(first.subscriptions().getFirst().acknowledged == 2 && second.subscriptions().getFirst().acknowledged == 2,
                    "A reopened task did not consume the retained commit");
            System.out.println(Codec.encode(Map.of("productDriver", primary.journalSettings().driver,
                    "journalTables", tables.size(), "hashModel", model,
                    "sharedTasks", result.affectedTasks(), "resumeFromAck", 1, "resumedAck", 2,
                    "originalCutSha256", result.checkpointSha256(), "syntheticSourcePositions", true,
                    "checks", List.of("shared-confirmation refusal", "exclusive NOWAIT lock refusal",
                            "failure after constraint renames rolls back", "unchanged relation/constraint/index IDs and full rows",
                            "original captured positions, raw and normalized records and subscriber receipts survive rollback/reapply",
                            "peer-only advancement invalidates rollback", "both tasks reopen and resume independently"))));
        }
    }

    private record Witness(String catalog, String contents, List<String> dependentView) {}

    private static Witness witness(Connection db, List<String> tables, String prefix) throws Exception {
        var tableData = new ArrayList<List<String>>();
        for (String current : tables) {
            String name = prefix + current.substring(CURRENT.length());
            tableData.add(query(db, "SELECT to_jsonb(t)::text FROM sync_log." + id(name) + " t ORDER BY 1"));
        }
        // Canonicalize names only. The relation OIDs, backing index definitions and constraint OIDs still have to match.
        List<String> objects = query(db, catalog("concat_ws('|',c.oid,c.relname,c.relkind,"
                + "CASE WHEN c.relkind='i' THEN pg_get_indexdef(c.oid) END)", "c.relkind IN ('r','i','v')"));
        List<String> constraints = query(db, "SELECT concat_ws('|',k.oid,k.conrelid,k.conindid,k.conname,pg_get_constraintdef(k.oid))"
                + " FROM pg_constraint k JOIN pg_namespace n ON n.oid=k.connamespace WHERE n.nspname='sync_log' ORDER BY k.oid");
        return new Witness(Codec.sha256(Codec.encode(List.of(objects, constraints)).replace(ORIGINAL, CURRENT)),
                Codec.sha256(Codec.encode(tableData)), query(db, "SELECT to_jsonb(v)::text FROM sync_log.observed_cut v ORDER BY 1"));
    }

    private static void seed(JdbcJournal journal, PipelineConfig config, String generation) throws Exception {
        journal.initialize(config.fingerprint(), generation, config.subscribers());
        var lease = journal.claim("fixture", 20_000);
        var store = new JdbcPublicationStore(journal, "pg", lease);
        store.activate(lease.epoch);
        for (int sequence = 1; sequence <= 2; sequence++) {
            var record = new Journal.Record();
            record.transaction = transaction(config.pipelineId, generation, sequence);
            record.sequence = journal.append(lease, record.transaction);
            check(record.sequence == sequence, "Unexpected original position");
            var normalized = journal.normalize(lease, record, Map.of(), Map.of(), (baseline, id) -> false);
            if (sequence == 1) {
                store.committed(lease.epoch, sequence, normalized.id, Codec.sha256(Codec.encode(normalized)));
                journal.acknowledge(lease, "pg", sequence);
            }
        }
        journal.release(lease);
    }

    private static void consumeOriginalCut(PipelineConfig config, String generation) throws Exception {
        try (var journal = new JdbcJournal(config.existingJournalSettings())) {
            journal.verifyIdentity(config.fingerprint(), config.subscribers());
            var expected = transaction(config.pipelineId, generation, 2);
            check(expected.position.equals(journal.captured()), "Capture position moved during migration");
            var pending = journal.read("pg", 10);
            check(pending.size() == 1 && pending.getFirst().sequence == 2
                    && Codec.encode(expected).equals(Codec.encode(pending.getFirst().transaction)), "Retained raw commit changed");
            var lease = journal.claim("reopened", 20_000);
            var store = new JdbcPublicationStore(journal, "pg", lease);
            var prior = store.activate(lease.epoch);
            check(prior.sequence == 1 && transaction(config.pipelineId, generation, 1).id.equals(prior.transactionId),
                    "Original publication receipt changed");
            check(journal.append(lease, expected) == 2, "Original source commit did not deduplicate");
            var normalized = journal.normalize(lease, pending.getFirst(), Map.of(), Map.of(), (baseline, id) -> false);
            store.committed(lease.epoch, 2, normalized.id, Codec.sha256(Codec.encode(normalized)));
            journal.acknowledge(lease, "pg", 2);
            journal.release(lease);
        }
    }

    private static SourceTransaction transaction(String pipeline, String generation, int sequence) {
        String sid = pipeline.equals("orders_1") ? "89acbe7c-bee7-11e8-ad21-0242ac120002" : "89acbe7c-bee7-11e8-ad21-0242ac120003";
        var result = new SourceTransaction();
        result.id = sid + ":" + sequence;
        result.streamGeneration = generation;
        result.position = new SourcePosition(1, "MYSQL", "source-" + pipeline,
                Map.of("gtidSet", sid + ":1-" + sequence, "file", "binlog.000001", "offset", Integer.toString(4 + sequence), "serverUuid", sid));
        return result;
    }

    private record HashModel(int tables, int modeledJournalPlacements, String duplicateIdentity,
                             String localUniqueOmitsDistributionKey) {}

    private static HashModel verifyHashModel(Connection db, List<String> tables) throws Exception {
        execute(db, "CREATE SCHEMA hash_model");
        for (String table : tables) {
            String qualified = "hash_model." + id(table);
            execute(db, "CREATE TABLE " + qualified + " (LIKE sync_log." + id(table) + " INCLUDING ALL) PARTITION BY HASH (pipeline_id)");
            for (int bucket = 0; bucket < 2; bucket++) {
                execute(db, "CREATE TABLE hash_model." + id(table + "_" + bucket) + " PARTITION OF "
                        + qualified + " FOR VALUES WITH (MODULUS 2, REMAINDER " + bucket + ")");
            }
            execute(db, "INSERT INTO " + qualified + " SELECT * FROM sync_log." + id(table));
        }
        List<String> placements = query(db, "SELECT count(DISTINCT tableoid) FROM hash_model.rm_job");
        int placementCount = Integer.parseInt(placements.getFirst());
        check(placementCount == 2, "Model fixture task IDs must exercise both hash buckets");
        expect("23505", () -> execute(db, "INSERT INTO hash_model.rm_receipt SELECT * FROM hash_model.rm_receipt LIMIT 1"));
        expect("0A000", () -> execute(db, "CREATE UNIQUE INDEX model_nondistribution_unique ON hash_model.rm_receipt(transaction_id)"));
        return new HashModel(tables.size(), placementCount, "23505", "0A000");
    }

    private static void makeLegacy(Connection db) throws Exception {
        for (String object : query(db, "SELECT c.relname || '|' || k.conname FROM pg_constraint k JOIN pg_class c"
                + " ON c.oid=k.conrelid JOIN pg_namespace n ON n.oid=c.relnamespace"
                + " WHERE n.nspname='sync_log' AND left(k.conname,3)='rm_' ORDER BY k.oid")) {
            String[] fields = object.split("\\|", 2);
            execute(db, "ALTER TABLE sync_log." + id(fields[0]) + " RENAME CONSTRAINT " + id(fields[1]) + " TO " + legacy(fields[1]));
        }
        for (String kind : List.of("i", "r")) {
            String command = "i".equals(kind) ? "INDEX" : "TABLE";
            for (String name : query(db, catalog("c.relname", "c.relkind='" + kind + "' AND left(c.relname,3)='rm_'")))
                execute(db, "ALTER " + command + " sync_log." + id(name) + " RENAME TO " + legacy(name));
        }
    }

    private static String catalog(String expression, String filter) {
        return "SELECT " + expression + " FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace"
                + " WHERE n.nspname='sync_log' AND (" + filter + ") ORDER BY c.oid";
    }

    private static String legacy(String current) { return id(ORIGINAL + current.substring(CURRENT.length())); }

    private static String id(String name) {
        check(name.matches("[a-z0-9_]+"), "Invalid fixture identifier");
        return "\"" + name + "\"";
    }

    private static List<String> query(Connection db, String sql) throws Exception {
        var result = new ArrayList<String>();
        try (var statement = db.createStatement(); var rows = statement.executeQuery(sql)) {
            while (rows.next()) result.add(rows.getString(1));
        }
        return result;
    }

    private static void execute(Connection db, String sql) throws Exception {
        try (var statement = db.createStatement()) { statement.execute(sql); }
    }

    @FunctionalInterface private interface Action { void run() throws Exception; }

    private static void expect(String expected, Action action) throws Exception {
        try { action.run(); }
        catch (IllegalStateException failure) {
            if (expected.equals(failure.getMessage())) return;
            throw failure;
        } catch (SQLException failure) {
            if (expected.equals(failure.getSQLState())) return;
            throw failure;
        }
        throw new AssertionError("Expected refusal: " + expected);
    }

    private static void check(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }
}
