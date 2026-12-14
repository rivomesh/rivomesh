package io.github.rivomesh.cdc;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public class TargetLayoutNative {
    private static final Map<String,String> RENAMES = new LinkedHashMap<>();
    private static final String FINGERPRINT = "a".repeat(64);
    static {
        RENAMES.put("rm3_sink_job", "rm_sink_job");
        RENAMES.put("rm3_sink_table", "rm_sink_table");
        RENAMES.put("_rivomesh_owner_v3", "_rivomesh_owner");
    }

    public static void main(String[] args) throws Exception {
        Class.forName("com.gbasedbt.jdbc.Driver");
        try (var db = connect(args[0]); var contender = connect(args[0])) {
            System.out.println(db.getMetaData().getDatabaseProductVersion());
            JdbcVendorProfiles.require("GBASE_8S").checkWriter(db, "rivosync");
            var settings = settings(args[0], "rivosync");
            require(Gbase8sProfile.controlTableIds(db).isEmpty(), "fresh database");
            require(Gbase8sProfile.receiptLayout(db, settings.receiptIdentity()) == Gbase8sProfile.ReceiptLayout.CURRENT,
                    "fresh canonical layout");
            Gbase8sProfile.requireCurrentLayout(db);
            require(Gbase8sProfile.reservedReceiptName("RM3_SINK_job")
                    && Gbase8sProfile.reservedReceiptName("RM_SINK_job"), "both prefixes reserved");
            sql(db, "CREATE TABLE unrelated(id INT PRIMARY KEY) LOCK MODE ROW");
            sql(db, "INSERT INTO unrelated VALUES (91)");
            sql(db, "CREATE VIEW rm_sink_job AS SELECT id FROM unrelated");
            denied(db, "GBASE8S_TARGET_LAYOUT_OBJECT_INVALID");
            sql(db, "DROP VIEW rm_sink_job");
            sql(db, "CREATE SEQUENCE rm_sink_job");
            denied(db, "GBASE8S_TARGET_LAYOUT_OBJECT_INVALID");
            sql(db, "DROP SEQUENCE rm_sink_job");
            System.out.println("FRESH_AND_RESERVED_COLLISION_VERIFIED");

            legacyReceipts(db, settings);
            sql(db, "CREATE VIEW receipt_cut AS SELECT stream_seq AS id FROM rm3_sink_job");
            var original = Gbase8sProfile.controlTableIds(db);
            denied(db, "GBASE8S_TARGET_MIGRATION_REQUIRED");
            var profile = Gbase8sProfile.INSTANCE;
            var legacy = profile.selectReceiptNames(db, settings.receiptIdentity());
            require(!legacy.current(), "existing legacy receipt layout");
            settings.id = "not-the-existing-subscription";
            deniedLayout(db, settings, "GBASE8S_TARGET_MIGRATION_REQUIRED");
            if (args.length > 1) refusedWriter(settings, "GBASE8S_TARGET_MIGRATION_REQUIRED");
            settings.id = "writer";
            settings.generation = "incorrect-generation";
            deniedLayout(db, settings, "GBASE8S_TARGET_MIGRATION_REQUIRED");
            settings.generation = "fixture-generation";
            if (args.length > 1) try (var writer = JdbcSink.existing(settings)) {
                require(writer.checkpoint().sequence == 37, "normal legacy reopen keeps checkpoint");
            }
            System.out.println("ONLY_THE_EXISTING_LEGACY_RECEIPT_IS_ADMITTED");
            sql(db, "CREATE TABLE rm_sink_table(id INT PRIMARY KEY) LOCK MODE ROW");
            denied(db, "GBASE8S_TARGET_LAYOUT_MIXED");
            if (args.length > 1) refusedWriter(settings, "GBASE8S_TARGET_LAYOUT_MIXED");
            var conflicting = Gbase8sProfile.controlTableIds(db);
            db.setAutoCommit(false);
            try {
                rename(db, "rm3_sink_job", "rm_sink_job");
                expectedSqlFailure(db, "RENAME TABLE rm3_sink_table TO rm_sink_table");
            } finally {
                db.rollback();
                db.setAutoCommit(true);
            }
            var partial = Gbase8sProfile.controlTableIds(db);
            require(partial.size() == conflicting.size() && !partial.containsKey("rm3_sink_job")
                    && conflicting.get("rm3_sink_job").equals(partial.get("rm_sink_job"))
                    && conflicting.get("rm3_sink_table").equals(partial.get("rm3_sink_table")),
                    "native DDL survives rollback at the first rename boundary");
            deniedLayout(db, settings, "GBASE8S_TARGET_LAYOUT_MIXED");
            if (args.length > 1) refusedWriter(settings, "GBASE8S_TARGET_LAYOUT_MIXED");
            require(value(db, "receipt_cut") == 37, "partial rename preserves dependent view");
            rename(db, "rm_sink_job", "rm3_sink_job");
            require(Gbase8sProfile.controlTableIds(db).equals(conflicting), "explicit reverse restored the original native cut");
            require(value(db, "receipt_cut") == 37, "reverse rename preserves dependent view");
            sql(db, "DROP TABLE rm_sink_table");
            System.out.println("NONATOMIC_RENAME_MIXED_REFUSAL_AND_EXPLICIT_REVERSE_VERIFIED");

            sql(contender, "SET LOCK MODE TO NOT WAIT");
            db.setAutoCommit(false);
            try {
                sql(db, "UPDATE rm3_sink_job SET stream_seq=38 WHERE pipeline_id='fixture'");
                int code = expectedSqlFailure(contender, "RENAME TABLE rm3_sink_job TO rm_sink_job");
                System.out.println("CONCURRENT_RENAME_BLOCKED=" + code);
            } finally {
                db.rollback();
                db.setAutoCommit(true);
            }
            require(Gbase8sProfile.controlTableIds(db).equals(original), "lock refusal keeps identity");

            for (var pair : RENAMES.entrySet()) rename(db, pair.getKey(), pair.getValue());
            Gbase8sProfile.requireCurrentLayout(contender);
            var canonical = Gbase8sProfile.controlTableIds(contender);
            require(canonical.size() == 3, "canonical object count");
            for (var pair : RENAMES.entrySet()) {
                require(original.get(pair.getKey()).equals(canonical.get(pair.getValue())), "preserved tabid " + pair.getValue());
            }
            require(value(contender, "rm_sink_job", "stream_seq") == 37, "checkpoint row preserved");
            require(value(contender, "rm_sink_table", "row_count") == 37, "snapshot row preserved");
            require(value(contender, "_rivomesh_owner", "count(*)") == 1, "ownership row preserved");
            Gbase8sProfile.checkControlTable(contender, "rm_sink_job", List.of("pipeline_id", "subscription_id"));
            Gbase8sProfile.checkControlTable(contender, "rm_sink_table", List.of("pipeline_id", "subscription_id", "table_id"));
            Gbase8sProfile.checkControlTable(contender, "_rivomesh_owner", List.of("table_name"));
            try {
                profile.requireReceiptNames(contender, settings.receiptIdentity(), legacy);
                throw new AssertionError("Stale legacy writer accepted an already canonical database");
            } catch (IllegalStateException expected) {
                require("GBASE8S_TARGET_LAYOUT_CHANGED".equals(expected.getMessage()), "pending legacy writer refused after rename");
            }
            require(value(contender, "receipt_cut") == 37, "rename preserves dependent view");
            require(value(contender, "unrelated") == 91, "unrelated row unchanged");
            System.out.println("CANONICAL_RENAMES_PRESERVE_NATIVE_IDS_ROWS_KEYS_AND_VIEW");
        }
        if (args.length > 1) canonicalWriter(args[1]);
    }

    private static JdbcSink.Settings settings(String url, String database) {
        var result = new JdbcSink.Settings();
        result.url = url;
        result.driver = "com.gbasedbt.jdbc.Driver";
        result.username = "gbasedbt";
        result.password = System.getenv("RIVOMESH_GBASE8S_TEST_PASSWORD");
        result.setWireProduct("GBASE_8S");
        result.pipelineId = "fixture";
        result.id = "writer";
        result.fingerprint = FINGERPRINT;
        result.generation = "fixture-generation";
        result.metadataSchema = database;
        result.databases.put("source", database);
        return result;
    }

    private static void legacyReceipts(Connection db, JdbcSink.Settings settings) throws SQLException {
        sql(db, """
                CREATE TABLE rm3_sink_job (pipeline_id VARCHAR(128) NOT NULL, subscription_id VARCHAR(128) NOT NULL,
                    fingerprint VARCHAR(64) NOT NULL, generation VARCHAR(128) NOT NULL, epoch BIGINT NOT NULL,
                    stream_seq BIGINT NOT NULL, transaction_id LVARCHAR(512), transaction_hash VARCHAR(64),
                    PRIMARY KEY(pipeline_id,subscription_id)) LOCK MODE ROW
                """);
        sql(db, """
                CREATE TABLE rm3_sink_table (pipeline_id VARCHAR(128) NOT NULL, subscription_id VARCHAR(128) NOT NULL,
                    table_id VARCHAR(64) NOT NULL, schema_version INTEGER NOT NULL, schema_hash VARCHAR(64) NOT NULL,
                    snapshot_id VARCHAR(36), snapshot_state VARCHAR(16), next_part INTEGER NOT NULL, row_count BIGINT NOT NULL,
                    last_part_hash VARCHAR(64), PRIMARY KEY(pipeline_id,subscription_id,table_id)) LOCK MODE ROW
                """);
        sql(db, "INSERT INTO rm3_sink_job VALUES ('fixture','writer','" + FINGERPRINT
                + "','fixture-generation',2,0,NULL,NULL)");
        require(!Gbase8sProfile.INSTANCE.selectReceiptNames(db, settings.receiptIdentity()).current(),
                "empty legacy receipt layout");
        sql(db, "INSERT INTO rm3_sink_table VALUES ('fixture','writer','a-table',1,'" + FINGERPRINT
                + "','snapshot','COMPLETE',1,37,'" + FINGERPRINT + "')");
        deniedLayout(db, settings, "GBASE8S_TARGET_LAYOUT_INCOMPLETE");
        sql(db, "UPDATE rm3_sink_job SET stream_seq=37,transaction_id='legacy-transaction',transaction_hash='"
                + FINGERPRINT + "'");
        deniedLayout(db, settings, "GBASE8S_TARGET_LAYOUT_INCOMPLETE");
        sql(db, """
                CREATE TABLE _rivomesh_owner_v3 (table_name VARCHAR(128) PRIMARY KEY,pipeline_id VARCHAR(128) NOT NULL,
                    subscription_id VARCHAR(128) NOT NULL,generation VARCHAR(128) NOT NULL) LOCK MODE ROW
                """);
        deniedLayout(db, settings, "GBASE8S_TARGET_LAYOUT_INCOMPLETE");
        sql(db, "INSERT INTO _rivomesh_owner_v3 VALUES ('unrelated','fixture','writer','fixture-generation')");
    }

    private static void canonicalWriter(String url) throws Exception {
        var settings = settings(url, "rivo_current8s");
        var model = new TableSchema();
        model.database = "source";
        model.sourceEngine = "InnoDB";
        model.name = "orders";
        model.id = TableSchema.identity(model.database, "", model.name);
        var id = new TableSchema.Column();
        id.name = "id";
        id.type = TableSchema.Type.INT64;
        id.nullable = false;
        model.columns.add(id);
        model.primaryKey.add(id.name);
        var snapshot = new Journal.SnapshotState();
        snapshot.tableId = model.id;
        snapshot.schemaVersion = model.version;
        snapshot.snapshotId = UUID.randomUUID().toString();
        snapshot.state = "COMPLETE";
        try (var target = new JdbcSink(settings)) {
            target.activate(1);
            target.prepare(1, model);
            target.beginSnapshot(1, model, snapshot);
            target.finishSnapshot(1, model, snapshot);
            target.apply(1, 1, insertion(model, settings.generation, 1));
        }
        try (var target = JdbcSink.existing(settings)) {
            require(target.activate(2).sequence == 1, "canonical checkpoint survived native reopen");
            target.prepare(2, model);
            require(snapshot.snapshotId.equals(target.beginSnapshot(2, model, snapshot).snapshotId), "same snapshot after native reopen");
            target.apply(2, 2, insertion(model, settings.generation, 2));
            target.apply(2, 2, insertion(model, settings.generation, 2));
            require(target.checkpoint().sequence == 2, "canonical writer advances from original checkpoint");
        }
        try (var db = connect(url)) {
            require(Gbase8sProfile.controlTableIds(db).keySet().equals(Gbase8sProfile.ReceiptLayout.CURRENT.tables()),
                    "fresh writer initialized only canonical receipts and ownership");
            require(value(db, "orders", "count(*)") == 2, "replay kept exactly two business rows");
        }
        System.out.println("WRITER_REOPENS_LEGACY_AND_COMMITS_AND_REOPENS_CANONICAL");
    }

    private static SourceTransaction insertion(TableSchema model, String generation, int id) {
        var transaction = new SourceTransaction();
        transaction.id = "txn-" + id;
        transaction.streamGeneration = generation;
        transaction.position = new io.github.rivomesh.api.SourcePosition(1, "MYSQL", "source",
                Map.of("gtid", "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:" + id));
        var change = new Change();
        change.eventId = model.id + ":event-" + id;
        change.tableId = model.id;
        change.schemaVersion = model.version;
        change.operation = Change.Operation.INSERT;
        change.after = List.of(Cell.value(Integer.toString(id)));
        transaction.changes = List.of(change);
        return transaction;
    }

    private static Connection connect(String url) throws SQLException {
        return DriverManager.getConnection(url, "gbasedbt", System.getenv("RIVOMESH_GBASE8S_TEST_PASSWORD"));
    }

    private static void rename(Connection db, String previous, String next) throws SQLException {
        sql(db, "RENAME TABLE " + previous + " TO " + next);
    }

    private static void sql(Connection db, String text) throws SQLException {
        try (var statement = db.createStatement()) {
            statement.setQueryTimeout(5);
            statement.execute(text);
        }
    }

    private static int value(Connection db, String table) throws SQLException {
        return value(db, table, "id");
    }

    private static int value(Connection db, String table, String column) throws SQLException {
        try (var statement = db.createStatement(); var rows = statement.executeQuery("SELECT " + column + " FROM " + table)) {
            require(rows.next(), "missing fixture row " + table);
            int id = rows.getInt(1);
            require(!rows.next(), "duplicate fixture row " + table);
            return id;
        }
    }

    private static int expectedSqlFailure(Connection db, String text) throws SQLException {
        try { sql(db, text); }
        catch (SQLException expected) { return expected.getErrorCode(); }
        throw new AssertionError("Expected native SQL failure: " + text);
    }

    private static void denied(Connection db, String code) throws SQLException {
        try { Gbase8sProfile.requireCurrentLayout(db); }
        catch (IllegalStateException expected) {
            if (code.equals(expected.getMessage())) return;
            throw expected;
        }
        throw new AssertionError("Expected layout refusal " + code);
    }

    private static void deniedLayout(Connection db, JdbcSink.Settings settings, String code) throws SQLException {
        try { Gbase8sProfile.receiptLayout(db, settings.receiptIdentity()); }
        catch (IllegalStateException expected) {
            if (code.equals(expected.getMessage())) return;
            throw expected;
        }
        throw new AssertionError("Expected receipt admission refusal " + code);
    }

    private static void refusedWriter(JdbcSink.Settings settings, String code) throws Exception {
        try (var writer = new JdbcSink(settings)) {
            throw new AssertionError("Writer initialized a blocked target layout");
        } catch (IllegalStateException expected) {
            if (!code.equals(expected.getMessage())) throw expected;
        }
    }

    private static void require(boolean okay, String issue) {
        if (!okay) throw new AssertionError(issue);
    }
}
