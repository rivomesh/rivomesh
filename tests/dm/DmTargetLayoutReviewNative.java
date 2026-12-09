package io.github.rivomesh.cdc;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.Sql;
import io.github.rivomesh.api.SourcePosition;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

/** Dedicated synthetic normalized input, real Dameng target and file-backed journal. */
public final class DmTargetLayoutReviewNative {
    static final String GENERATION = "dm-native-layout";
    static final String CONTROL = "DM_LAYOUT_CONTROL";
    static final String BUSINESS = "DM_LAYOUT_BUSINESS";
    static final String RECEIPT = CONTROL + ".\"rm3_sink_job\"";
    private static final String SOURCE = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";

    private DmTargetLayoutReviewNative() {}

    public static void main(String[] args) throws Exception {
        require(args.length == 1, "Expected disposable journal directory");
        var config = config(args[0]);
        var target = config.targets.getFirst();
        var settings = config.targetSettings(target, GENERATION);
        String snapshotId = initializeLegacy(config);

        var initial = new ReceiptLayoutReview("DM").review(config, target.id);
        require(initial.version().startsWith("8.1.4.") && "LEGACY".equals(initial.layout()) && initial.acknowledged() == 1
                && initial.snapshots() == 1 && initial.ownershipRows() == 1 && "1".equals(initial.ddlAutoCommit()),
                "Unexpected legacy review");
        require(initial.equals(new ReceiptLayoutReview("DM").review(config, target.id)), "Read-only proof must be repeatable");
        var originalPlan = new ReceiptLayoutReview("DM").plan(config, target.id);
        verifyObservation(config, originalPlan, "ORIGINAL_LAYOUT", 0);
        execute(settings, "CREATE TABLE " + CONTROL + ".\"rm_sink_job\" (ID INT)");
        refuses(config, "NAME_COLLISION");
        execute(settings, "DROP TABLE " + CONTROL + ".\"rm_sink_job\"");
        execute(settings, "CREATE VIEW " + CONTROL + ".DEPENDENT_RECEIPT AS SELECT stream_seq FROM " + RECEIPT);
        refuses(config, "DEPENDENT_OBJECT");
        execute(settings, "DROP VIEW " + CONTROL + ".DEPENDENT_RECEIPT");
        execute(settings, "UPDATE " + RECEIPT + " SET stream_seq=9");
        refuses(config, "CHECKPOINT_MISMATCH");
        execute(settings, "UPDATE " + RECEIPT + " SET stream_seq=1");
        execute(settings, "INSERT INTO " + BUSINESS + ".\"_rivomesh_owner_v3\" "
                + "VALUES ('foreign_table','foreign_job','foreign_target','foreign_generation')");
        refuses(config, "SHARED_SCOPE");
        execute(settings, "DELETE FROM " + BUSINESS + ".\"_rivomesh_owner_v3\" WHERE table_name='foreign_table'");
        require(initial.equals(new ReceiptLayoutReview("DM").review(config, target.id)), "Refusals preserve original proof");

        verifyDefaultDdlCommits(settings);
        execute(settings, "ALTER TABLE " + CONTROL + ".\"rm3_sink_table\" RENAME TO \"rm_sink_table\"");
        refuses(config, "MIXED_LAYOUT");
        verifyObservation(config, originalPlan, "SNAPSHOT_RECEIPT_RENAMED", 1);
        execute(settings, "ALTER TABLE " + BUSINESS + ".\"_rivomesh_owner_v3\" RENAME TO \"_rivomesh_owner\"");
        refuses(config, "MIXED_LAYOUT");
        verifyObservation(config, originalPlan, "OWNERSHIP_RENAMED", 2);
        execute(settings, "ALTER TABLE " + RECEIPT + " RENAME TO \"rm_sink_job\"");
        var renamed = new ReceiptLayoutReview("DM").review(config, target.id);
        require("CURRENT".equals(renamed.layout()) && initial.proofSha256().equals(renamed.proofSha256()),
                "Native rename changed object IDs, snapshots, receipts or ownership");
        verifyObservation(config, originalPlan, "CURRENT_LAYOUT", 3);
        execute(settings, "ALTER TABLE " + CONTROL + ".\"rm_sink_job\" RENAME TO \"rm3_sink_job\"");
        execute(settings, "ALTER TABLE " + BUSINESS + ".\"_rivomesh_owner\" RENAME TO \"_rivomesh_owner_v3\"");
        execute(settings, "ALTER TABLE " + CONTROL + ".\"rm_sink_table\" RENAME TO \"rm3_sink_table\"");
        require(initial.equals(new ReceiptLayoutReview("DM").review(config, target.id)), "Fixture restoration changed original proof");

        resume(config, snapshotId);
        var latest = new ReceiptLayoutReview("DM").review(config, target.id);
        require(latest.acknowledged() == 2 && !latest.proofSha256().equals(initial.proofSha256()),
                "Pending transaction did not update original receipt");
        requireStalePlan(config, originalPlan);
        System.out.println(Codec.encode(Map.of("status", "PASS", "legacy", initial, "renamed", renamed, "resumed", latest,
                "plannedObservationStages", 4,
                "refused", List.of("active lease", "name collision", "dependent view", "receipt drift", "shared owner", "mixed layout"),
                "ddlRollbackAvailable", false, "retainedSourcePosition", true, "retainedSnapshot", true)));
    }

    static String initializeLegacy(PipelineConfig config) throws Exception {
        var settings = config.targetSettings(config.targets.getFirst(), GENERATION);
        try (var db = connect(settings); var statement = db.createStatement()) {
            String schema = Sql.pg(settings.metadataSchema);
            if (!DmProfile.schemaExists(db, settings.metadataSchema)) statement.execute("CREATE SCHEMA " + schema);
            String job = schema + ".\"rm3_sink_job\"";
            if (!DmProfile.tableExists(db, settings.metadataSchema, "rm3_sink_job")) statement.execute("CREATE TABLE " + job + """
                     (pipeline_id VARCHAR(128) NOT NULL,subscription_id VARCHAR(128) NOT NULL,
                     fingerprint VARCHAR(64) NOT NULL,generation VARCHAR(128) NOT NULL,epoch BIGINT NOT NULL,
                     stream_seq BIGINT NOT NULL,transaction_id VARCHAR(512),transaction_hash VARCHAR(64),
                     PRIMARY KEY(pipeline_id,subscription_id))
                    """);
            if (!DmProfile.tableExists(db, settings.metadataSchema, "rm3_sink_table")) statement.execute("CREATE TABLE "
                    + schema + """
                    ."rm3_sink_table" (pipeline_id VARCHAR(128) NOT NULL,subscription_id VARCHAR(128) NOT NULL,
                     table_id VARCHAR(64) NOT NULL,schema_version INTEGER NOT NULL,schema_hash VARCHAR(64) NOT NULL,
                     snapshot_id VARCHAR(36),snapshot_state VARCHAR(16),next_part INTEGER NOT NULL,row_count BIGINT NOT NULL,
                     last_part_hash VARCHAR(64),PRIMARY KEY(pipeline_id,subscription_id,table_id))
                    """);
            try (var seed = db.prepareStatement("INSERT INTO " + job
                    + " (pipeline_id,subscription_id,fingerprint,generation,epoch,stream_seq) VALUES (?,?,?,?,0,0)")) {
                seed.setString(1, settings.pipelineId);
                seed.setString(2, settings.id);
                seed.setString(3, settings.fingerprint);
                seed.setString(4, settings.generation);
                seed.executeUpdate();
            }
        }
        return initialize(config);
    }

    static String initialize(PipelineConfig config) throws Exception {
        var target = config.targets.getFirst();
        var settings = config.targetSettings(target, GENERATION);
        var table = table();
        var first = transaction(table, 2);
        String artifactHash = Codec.sha256(Codec.encode(first));
        try (var journal = new JdbcJournal(config.journalSettings()); var sink = new JdbcSink(settings)) {
            journal.initialize(config.fingerprint(), GENERATION, config.subscribers());
            var lease = journal.claim("fixture-original", 30000);
            sink.activate(lease.epoch);
            journal.saveSchema(lease, table);
            journal.baseline(lease, position(1));
            var snapshot = journal.beginSnapshot(lease, "source", table, position(1));
            journal.appendSnapshot(lease, snapshot, 0, List.of(List.of(Cell.value("1"))));
            journal.finishSnapshot(lease, snapshot);
            String snapshotId = snapshot.snapshotId;
            snapshot = journal.snapshot("source", table.id);
            sink.prepare(lease.epoch, table);
            sink.beginSnapshot(lease.epoch, table, snapshot);
            var part = new Journal.SnapshotPart();
            part.rows = List.of(List.of(Cell.value("1")));
            sink.snapshotPart(lease.epoch, table, snapshotId, part);
            sink.finishSnapshot(lease.epoch, table, snapshot);
            journal.acknowledgeSnapshot(lease, target.id, snapshot);
            require(journal.append(lease, first) == 1, "First native sequence");
            sink.apply(lease.epoch, 1, first);
            journal.acknowledge(lease, target.id, 1);
            require(sink.checkpoint().transactionHash.equals(artifactHash), "First native receipt");
            refuses(config, "STOP_WORKER_REQUIRED");
            journal.release(lease);
            return snapshotId;
        }
    }

    static void resume(PipelineConfig config, String snapshotId) throws Exception {
        var target = config.targets.getFirst();
        var settings = config.targetSettings(target, GENERATION);
        var table = table();
        String artifactHash = Codec.sha256(Codec.encode(transaction(table, 2)));
        try (var journal = new JdbcJournal(config.existingJournalSettings()); var sink = JdbcSink.existing(settings)) {
            var lease = journal.claim("fixture-resumed", 30000);
            var checkpoint = sink.activate(lease.epoch);
            require(checkpoint.sequence == 1 && checkpoint.transactionHash.equals(artifactHash)
                    && journal.snapshot("source", table.id).snapshotId.equals(snapshotId)
                    && journal.captured().equals(position(2)), "Restart did not resume original logical and physical cut");
            sink.prepare(lease.epoch, table);
            var next = transaction(table, 3);
            require(journal.append(lease, next) == 2, "Next native sequence");
            sink.apply(lease.epoch, 2, next);
            sink.apply(lease.epoch, 2, next);
            journal.acknowledge(lease, target.id, 2);
            try (var db = connect(settings); var sql = db.createStatement();
                 var rows = sql.executeQuery("SELECT ID FROM " + Sql.pg(target.mappings.get("origin")) + ".LEDGER_ITEMS ORDER BY ID")) {
                for (int id = 1; id<=3; id++) require(rows.next() && rows.getInt(1)==id, "Native business rows changed");
                require(!rows.next(), "Duplicate replay reached target");
            }
            journal.release(lease);
        }
    }

    static void requireStalePlan(PipelineConfig config, ReceiptLayoutReview.Plan originalPlan) throws Exception {
        try {
            new ReceiptLayoutReview("DM").observe(config, config.targets.getFirst().id, originalPlan);
            throw new AssertionError("Original plan survived target and journal progress");
        } catch (IllegalStateException refused) {
            require("DM_TARGET_REVIEW_PLAN_CUT_MISMATCH".equals(refused.getMessage()), "Expected changed cut refusal");
        }
    }

    static ReceiptLayoutReview.RenameObservation verifyObservation(PipelineConfig config, ReceiptLayoutReview.Plan plan,
                                                                    String stage, int count)
            throws Exception {
        var observed = new ReceiptLayoutReview("DM").observe(config, "dm", plan);
        require(stage.equals(observed.stage()) && observed.renamedObjects() == count
                && observed.review().proofSha256().equals(plan.cut().receiptSha256()),
                "Unexpected Dameng rename observation");
        return observed;
    }

    static PipelineConfig config(String journalDir) {
        var result = new PipelineConfig();
        result.pipelineId = "dm-target-layout-native";
        result.source.clusterId = "dm-layout-fixture-source";
        result.source.username = "fixture-reader";
        result.databases.add("origin");
        result.journal.path = journalDir;
        var target = new PipelineConfig.Target();
        target.id = "dm";
        target.setProductId("DM");
        target.url = System.getenv("DM_LAYOUT_URL");
        target.username = "SYSDBA";
        target.password = System.getenv("DM_LAYOUT_PASSWORD");
        target.metadataSchema = CONTROL;
        target.mappings.put("origin", BUSINESS);
        result.targets.add(target);
        return result;
    }

    private static TableSchema table() {
        var table = new TableSchema();
        table.database = "origin";
        table.name = "LEDGER_ITEMS";
        table.id = TableSchema.identity(table.database, "", table.name);
        table.primaryKey.add("ID");
        var id = new TableSchema.Column();
        id.name = "ID";
        id.type = TableSchema.Type.INT64;
        id.nullable = false;
        table.columns.add(id);
        return table;
    }

    private static SourcePosition position(int ordinal) {
        return new SourcePosition(1, "MYSQL", "dm-layout-fixture-source", Map.of(
                "gtidSet", SOURCE + (ordinal == 1 ? ":1" : ":1-" + ordinal), "file", "bin.000001",
                "offset", Integer.toString(100 + ordinal), "serverUuid", SOURCE));
    }

    private static SourceTransaction transaction(TableSchema table, int ordinal) {
        var transaction = new SourceTransaction();
        transaction.id = SOURCE + ":" + ordinal;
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

    private static void verifyDefaultDdlCommits(JdbcSink.Settings settings) throws SQLException {
        execute(settings, "CREATE TABLE " + CONTROL + ".DDL_MARKER (ID INT PRIMARY KEY)");
        execute(settings, "CREATE TABLE " + CONTROL + ".DDL_ORIGINAL (ID INT PRIMARY KEY)");
        try (var db = connect(settings); var sql = db.createStatement()) {
            db.setAutoCommit(false);
            sql.executeUpdate("INSERT INTO " + CONTROL + ".DDL_MARKER VALUES (1)");
            sql.execute("ALTER TABLE " + CONTROL + ".DDL_ORIGINAL RENAME TO DDL_RENAMED");
            db.rollback();
            require(DmProfile.tableExists(db, CONTROL, "DDL_RENAMED") && !DmProfile.tableExists(db, CONTROL, "DDL_ORIGINAL"),
                    "Default Dameng rename must remain after rollback");
            try (var rows = sql.executeQuery("SELECT ID FROM " + CONTROL + ".DDL_MARKER")) {
                require(rows.next() && rows.getInt(1) == 1, "Dameng DDL implicitly committed preceding DML");
            }
        }
    }

    static Connection connect(JdbcSink.Settings settings) throws SQLException {
        return JdbcConnections.open(settings.driver, settings.url, settings.username, settings.password);
    }

    static void execute(JdbcSink.Settings settings, String query) throws SQLException {
        try (var db = connect(settings); var sql = db.createStatement()) {
            sql.setQueryTimeout(5);
            sql.execute(query);
        }
    }

    static void refuses(PipelineConfig config, String reason) throws Exception {
        try {
            new ReceiptLayoutReview("DM").review(config, "dm");
        } catch (IllegalStateException failure) {
            require(("DM_TARGET_REVIEW_" + reason).equals(failure.getMessage()),
                    "Unexpected Dameng refusal " + failure.getMessage());
            return;
        }
        throw new AssertionError("Expected Dameng refusal " + reason);
    }

    static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }
}
