package io.github.rivomesh.cdc;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/** Acceptance model only. PostgreSQL hash partitions represent different DN placements. */
public final class DistributedBaselineModel {
    private static final String LOCK_TABLES = "LOCK TABLE model_meta.rm_sink_job,model_meta.rm_sink_table,"
            + "model_data._rivomesh_owner,model_data.orders_a,model_data.orders_b IN SHARE ROW EXCLUSIVE MODE NOWAIT";
    private static final String PIPELINE = "baseline_model";
    private static final String GENERATION = "fixture-generation";
    private static final String SNAPSHOT_A = "source-cut-a";
    private static final String SNAPSHOT_B = "source-cut-b";
    private static final long EPOCH = 3;
    private static final List<String> EXPECTED_A = List.of("1|101|alpha", "3|202|beta");
    private static final List<String> PARTICIPANTS = List.of("model_meta.rm_sink_job", "model_meta.rm_sink_table",
            "model_data._rivomesh_owner", "model_data.orders_a", "model_data.orders_b");
    private static final Map<String, String> PLAN = Map.of(
            "business", "PRIMARY KEY (tenant_id,order_id) DISTRIBUTE BY HASH (tenant_id)",
            "ownership", "PRIMARY KEY (table_name) DISTRIBUTE BY HASH (table_name)",
            "job", "PRIMARY KEY (pipeline_id,subscription_id) DISTRIBUTE BY HASH (pipeline_id)",
            "table", "PRIMARY KEY (pipeline_id,subscription_id,table_id) DISTRIBUTE BY HASH (pipeline_id)");

    private DistributedBaselineModel() {}

    public static void main(String[] args) throws Exception {
        String coordinatorA = args[0], coordinatorB = args[1];
        try (var direct = connect(coordinatorB, "rivo_observer")) {
            if (args[2].equals("reopen")) {
                require(resolve(direct, state(1), state(2)) == 2, "Recovered commit receipt changed after crash");
                require(business(direct).equals(List.of("1|101|seq-2", "3|202|seq-2")), "Committed business rows changed");
                System.out.println(Codec.encode(Map.of("reopenedAcknowledgment", 2, "receiptDigest", digest(state(2)),
                        "placementDigest", placementDigest(direct))));
                return;
            }
            if (!args[2].equals("exercise")) throw new IllegalArgumentException("Unexpected model phase");
            expect("GAUSSDB_TARGET_ENGINE_MISMATCH", () -> GaussTargetProfile.requireWritable(direct, TargetProduct.GAUSSDB));
            setup(direct);
            long rowsOnDistinctPartitions = Long.parseLong(one(direct, "SELECT count(DISTINCT tableoid) FROM model_data.orders_a"));
            require(rowsOnDistinctPartitions == 2, "Fixture does not cover both modeled DN placements");
            assertEmpty(direct);

            try (var competing = connect(coordinatorA, "rivo_competing")) {
                begin(competing);
                execute(competing, "INSERT INTO model_data.orders_b VALUES (1,1,'competing')");
                expect("55P03", () -> adopt(direct, false));
                assertEmpty(direct);
                competing.rollback();

                begin(competing);
                execute(competing, LOCK_TABLES);
                begin(direct);
                execute(direct, "SET LOCAL lock_timeout='150ms'");
                // Direct access to a child represents a writer at a different modeled placement.
                expect("55P03", () -> execute(direct, "UPDATE model_data.orders_a_1 SET details='forbidden'"));
                direct.rollback();
                require("2".equals(one(direct, "SELECT count(*) FROM model_data.orders_a")), "Committed reads should continue");
                competing.rollback();
            }

            expect("BASELINE_CONTENT_MISMATCH", () -> adopt(direct, true));
            assertEmpty(direct);
            require(business(direct).equals(EXPECTED_A), "Failed baseline changed original business data");
            adopt(direct, false);
            require(readState(direct).equals(state(0)), "Baseline does not match original snapshots and ownership");

            try (var stale = connect(coordinatorB, "rivo_readonly")) {
                execute(stale, "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY");
                expect("WRITABLE_COORDINATOR_REQUIRED", () -> resolve(stale, state(0), state(1)));
            }

            loseCommit(coordinatorA, "rivo_before_commit", 1);
            require(afterDisconnect(direct, state(0), state(1)) == 0, "Rollback did not retain the original receipt");
            require(business(direct).equals(EXPECTED_A), "Rollback changed a modeled DN business row");
            apply(direct, 1, EPOCH);
            require(resolve(direct, state(0), state(1)) == 1, "Safe retry did not advance");
            require(business(direct).equals(List.of("1|101|seq-1", "3|202|seq-1")), "Replay did not update both modeled DNs");

            loseCommit(coordinatorA, "rivo_after_commit", 2);
            require(afterDisconnect(direct, state(1), state(2)) == 2, "Detached acknowledgment did not resolve to exact receipt");
            require(business(direct).equals(List.of("1|101|seq-2", "3|202|seq-2")), "Committed retry changed placement results");
            expect("TASK_REVISION_MISMATCH", () -> apply(direct, 2, EPOCH));
            expect("TASK_REVISION_MISMATCH", () -> apply(direct, 3, EPOCH - 1));

            rejectSplitEvidence(direct);
            require(readState(direct).equals(state(2)), "Negative checks did not restore original receipts");
            System.out.println(Codec.encode(Map.of("modeledBusinessPlacements", rowsOnDistinctPartitions, "gaussSqlPlan", PLAN,
                    "baselineSnapshotIds", List.of(SNAPSHOT_A, SNAPSHOT_B), "acknowledged", 2, "receiptDigest", digest(state(2)),
                    "placementDigest", placementDigest(direct), "jdbcDriver", direct.getMetaData().getDriverName(),
                    "checks", List.of("empty routed table insert blocks adoption across endpoints",
                            "adoption locks also block writes to a child relation while committed reads continue",
                            "same-size different rows roll back every ownership and snapshot",
                            "read-only endpoint cannot reconcile", "disconnect before COMMIT rolls back both business and receipt",
                            "lost COMMIT result reconciles exact receipt and avoids replay", "stale epoch and duplicate replay refused",
                            "partial receipt, missing job, altered digest and another task's ownership refuse to resolve",
                            "a detached placement prevents acknowledgment even when every receipt is intact"))));
        }
    }

    private static void setup(Connection connection) throws SQLException {
        execute(connection, "CREATE SCHEMA model_meta");
        execute(connection, "CREATE SCHEMA model_data");
        execute(connection, "CREATE TABLE model_meta.rm_sink_job (pipeline_id text,subscription_id text, generation text NOT NULL,"
                + "epoch bigint NOT NULL,stream_seq bigint NOT NULL,transaction_id text,transaction_hash text,layout_hash text NOT NULL,"
                + "PRIMARY KEY(pipeline_id,subscription_id)) PARTITION BY HASH (pipeline_id)");
        execute(connection, "CREATE TABLE model_meta.rm_sink_table (pipeline_id text,subscription_id text,table_id text,"
                + "snapshot_id text NOT NULL,PRIMARY KEY(pipeline_id,subscription_id,table_id)) PARTITION BY HASH (pipeline_id)");
        execute(connection, "CREATE TABLE model_data._rivomesh_owner (table_name text PRIMARY KEY,pipeline_id text NOT NULL,"
                + "subscription_id text NOT NULL,generation text NOT NULL) PARTITION BY HASH (table_name)");
        for (String table : List.of("orders_a", "orders_b"))
            execute(connection, "CREATE TABLE model_data." + table + " (tenant_id bigint,order_id bigint,details text NOT NULL,"
                    + "PRIMARY KEY (tenant_id,order_id)) PARTITION BY HASH (tenant_id)");
        for (String table : PARTICIPANTS)
            for (int bucket = 0; bucket < 2; bucket++) execute(connection, "CREATE TABLE " + table + "_" + bucket
                    + " PARTITION OF " + table + " FOR VALUES WITH (MODULUS 2, REMAINDER " + bucket + ")");
        execute(connection, "INSERT INTO model_meta.rm_sink_job VALUES ('" + PIPELINE + "','gauss','" + GENERATION
                + "'," + EPOCH + ",0,NULL,NULL,'" + placementDigest(connection) + "')");
        execute(connection, "INSERT INTO model_data.orders_a VALUES (1,101,'alpha'),(3,202,'beta')");
    }

    private static void adopt(Connection connection, boolean mismatch) throws SQLException {
        begin(connection);
        try {
            execute(connection, LOCK_TABLES);
            requirePlacements(connection);
            require(rows(connection, "SELECT tenant_id FROM model_data.orders_b").isEmpty(), "Empty routed table changed");
            recordBaseline(connection, "orders_b", SNAPSHOT_B);
            List<String> expectedA = mismatch ? List.of("1|101|wrong", "3|202|beta") : EXPECTED_A;
            if (!business(connection).equals(expectedA)) throw new IllegalStateException("BASELINE_CONTENT_MISMATCH");
            recordBaseline(connection, "orders_a", SNAPSHOT_A);
            connection.commit();
        } finally {
            end(connection);
        }
    }

    private static void recordBaseline(Connection connection, String name, String snapshot) throws SQLException {
        execute(connection, "INSERT INTO model_data._rivomesh_owner VALUES ('" + name + "','" + PIPELINE + "','gauss','" + GENERATION + "')");
        execute(connection, "INSERT INTO model_meta.rm_sink_table VALUES ('" + PIPELINE + "','gauss','" + name + "','" + snapshot + "')");
    }

    private static void apply(Connection connection, int sequence, long epoch) throws SQLException {
        begin(connection);
        try {
            requireWritable(connection);
            execute(connection, LOCK_TABLES);
            requirePlacements(connection);
            if (epoch != EPOCH || !readState(connection).equals(state(sequence - 1)))
                throw new IllegalStateException("TASK_REVISION_MISMATCH");
            execute(connection, "UPDATE model_data.orders_a SET details='seq-" + sequence + "'");
            execute(connection, "UPDATE model_meta.rm_sink_job SET stream_seq=" + sequence + ",transaction_id='txn-" + sequence
                    + "',transaction_hash='" + transactionHash(sequence) + "' WHERE pipeline_id='" + PIPELINE + "'");
            connection.commit();
        } finally {
            if (!connection.isClosed()) end(connection);
        }
    }

    private static void loseCommit(String url, String application, int sequence) throws Exception {
        try (var detached = connect(url, application)) {
            try {
                apply(detached, sequence, EPOCH);
                throw new AssertionError("Expected actual TCP disconnect during COMMIT");
            } catch (SQLException lost) {
                require(lost.getSQLState() != null && lost.getSQLState().startsWith("08"), "Unexpected disconnect state " + lost.getSQLState());
            }
        }
    }

    private static void rejectSplitEvidence(Connection connection) throws Exception {
        begin(connection);
        execute(connection, "DELETE FROM model_meta.rm_sink_table WHERE table_id='orders_b'");
        expect("RECEIPT_UNCONFIRMED", () -> compare(readState(connection), state(1), state(2)));
        connection.rollback();
        execute(connection, "DELETE FROM model_meta.rm_sink_job");
        expect("RECEIPT_UNCONFIRMED", () -> compare(readState(connection), state(1), state(2)));
        connection.rollback();
        execute(connection, "UPDATE model_data._rivomesh_owner SET pipeline_id='other_task' WHERE table_name='orders_b'");
        expect("RECEIPT_UNCONFIRMED", () -> compare(readState(connection), state(1), state(2)));
        connection.rollback();
        execute(connection, "UPDATE model_meta.rm_sink_job SET transaction_hash='altered'");
        expect("RECEIPT_UNCONFIRMED", () -> resolve(connection, state(1), state(2)));
        execute(connection, "UPDATE model_meta.rm_sink_job SET transaction_hash='" + transactionHash(2) + "'");
        execute(connection, "ALTER TABLE model_meta.rm_sink_job RENAME TO absent_rm_sink_job");
        expect("42P01", () -> resolve(connection, state(1), state(2)));
        execute(connection, "ALTER TABLE model_meta.absent_rm_sink_job RENAME TO rm_sink_job");
        begin(connection);
        execute(connection, "ALTER TABLE model_data.orders_a DETACH PARTITION model_data.orders_a_1");
        require(readState(connection).equals(state(2)), "Detached participant fixture must leave receipts intact");
        expect("PARTICIPANT_LAYOUT_UNCONFIRMED", () -> requirePlacements(connection));
        end(connection);
    }

    private record Receipt(List<String> job, List<String> snapshots, List<String> owners) {}

    private static Receipt readState(Connection connection) throws SQLException {
        return new Receipt(rows(connection, "SELECT generation||'|'||epoch||'|'||stream_seq||'|'||"
                + "coalesce(transaction_id,'')||'|'||coalesce(transaction_hash,'') FROM model_meta.rm_sink_job"
                + " WHERE pipeline_id='" + PIPELINE + "' AND subscription_id='gauss'"),
                rows(connection, "SELECT table_id||'|'||snapshot_id FROM model_meta.rm_sink_table"
                        + " WHERE pipeline_id='" + PIPELINE + "' AND subscription_id='gauss' ORDER BY table_id"),
                rows(connection, "SELECT table_name||'|'||pipeline_id||'|'||subscription_id||'|'||generation"
                        + " FROM model_data._rivomesh_owner ORDER BY table_name"));
    }

    private static Receipt state(int sequence) {
        String transaction = sequence == 0 ? "|" : "txn-" + sequence + "|" + transactionHash(sequence);
        return new Receipt(List.of(GENERATION + "|" + EPOCH + "|" + sequence + "|" + transaction),
                List.of("orders_a|" + SNAPSHOT_A, "orders_b|" + SNAPSHOT_B),
                List.of("orders_a|" + PIPELINE + "|gauss|" + GENERATION, "orders_b|" + PIPELINE + "|gauss|" + GENERATION));
    }

    private static String transactionHash(int sequence) { return Codec.sha256("fixture-transaction-" + sequence); }

    private static String digest(Receipt receipt) { return Codec.sha256(Codec.encode(receipt)); }

    private static int resolve(Connection connection, Receipt before, Receipt after) throws SQLException {
        begin(connection);
        try {
            requireWritable(connection);
            execute(connection, LOCK_TABLES);
            requirePlacements(connection);
            return compare(readState(connection), before, after);
        } finally {
            end(connection);
        }
    }

    private static int afterDisconnect(Connection connection, Receipt before, Receipt after) throws Exception {
        for (int attempt = 0; attempt < 10; attempt++) {
            try {
                return resolve(connection, before, after);
            } catch (SQLException failure) {
                if (!"55P03".equals(failure.getSQLState()) || attempt == 9) throw failure;
                Thread.sleep(50);
            }
        }
        throw new AssertionError("Model recovery did not reconcile");
    }

    private static String placementDigest(Connection connection) throws SQLException {
        var known = PARTICIPANTS.stream().map(table -> "'" + table + "'::regclass").toList();
        List<String> objects = rows(connection, "SELECT p.inhparent||'|'||p.inhrelid||'|'||pg_get_expr(c.relpartbound,c.oid)"
                + " FROM pg_inherits p JOIN pg_class c ON c.oid=p.inhrelid WHERE p.inhparent IN ("
                + String.join(",", known) + ") ORDER BY p.inhparent,p.inhrelid");
        if (objects.size() != 2 * PARTICIPANTS.size()) throw new IllegalStateException("PARTICIPANT_LAYOUT_UNCONFIRMED");
        return Codec.sha256(Codec.encode(objects));
    }

    private static void requirePlacements(Connection connection) throws SQLException {
        List<String> receipt = rows(connection, "SELECT layout_hash FROM model_meta.rm_sink_job"
                + " WHERE pipeline_id='" + PIPELINE + "' AND subscription_id='gauss'");
        if (receipt.size() != 1) throw new IllegalStateException("RECEIPT_UNCONFIRMED");
        if (!receipt.getFirst().equals(placementDigest(connection)))
            throw new IllegalStateException("PARTICIPANT_LAYOUT_UNCONFIRMED");
    }

    private static int compare(Receipt observed, Receipt before, Receipt after) {
        if (observed.equals(after)) return Integer.parseInt(after.job.getFirst().split("\\|", -1)[2]);
        if (observed.equals(before)) return Integer.parseInt(before.job.getFirst().split("\\|", -1)[2]);
        throw new IllegalStateException("RECEIPT_UNCONFIRMED");
    }

    private static void assertEmpty(Connection connection) throws SQLException {
        Receipt current = readState(connection);
        require(current.job.equals(state(0).job) && current.snapshots.isEmpty() && current.owners.isEmpty(),
                "Unverified baseline created a receipt or ownership");
    }

    private static List<String> business(Connection connection) throws SQLException {
        return rows(connection, "SELECT tenant_id||'|'||order_id||'|'||details FROM model_data.orders_a ORDER BY tenant_id,order_id");
    }

    private static void requireWritable(Connection connection) throws SQLException {
        if (!"on".equals(one(connection, "SELECT CASE WHEN NOT pg_is_in_recovery()"
                + " AND current_setting('transaction_read_only')='off' THEN 'on' ELSE 'off' END")))
            throw new IllegalStateException("WRITABLE_COORDINATOR_REQUIRED");
    }

    private static Connection connect(String url, String name) throws SQLException {
        var properties = new Properties();
        properties.setProperty("user", "fixture_owner");
        properties.setProperty("password", System.getenv("MODEL_DB_PASSWORD"));
        return new org.postgresql.Driver().connect(url + "&ApplicationName=" + name, properties);
    }

    private static void begin(Connection connection) throws SQLException { connection.setAutoCommit(false); }

    private static void end(Connection connection) throws SQLException {
        if (connection.isClosed()) return;
        connection.rollback();
        connection.setAutoCommit(true);
    }

    private static void execute(Connection connection, String sql) throws SQLException {
        try (var statement = connection.createStatement()) {
            statement.setQueryTimeout(5);
            statement.execute(sql);
        }
    }

    private static List<String> rows(Connection connection, String sql) throws SQLException {
        var result = new ArrayList<String>();
        try (var statement = connection.createStatement()) {
            statement.setQueryTimeout(5);
            try (var rows = statement.executeQuery(sql)) {
                while (rows.next()) result.add(rows.getString(1));
            }
        }
        return result;
    }

    private static String one(Connection connection, String sql) throws SQLException { return rows(connection, sql).getFirst(); }

    @FunctionalInterface private interface Operation { void run() throws Exception; }

    private static void expect(String expected, Operation operation) throws Exception {
        try {
            operation.run();
        } catch (SQLException error) {
            if (expected.equals(error.getSQLState())) return;
            throw error;
        } catch (IllegalStateException error) {
            if (expected.equals(error.getMessage())) return;
            throw error;
        }
        throw new AssertionError("Expected model rejection " + expected);
    }

    private static void require(boolean condition, String reason) {
        if (!condition) throw new AssertionError(reason);
    }
}
