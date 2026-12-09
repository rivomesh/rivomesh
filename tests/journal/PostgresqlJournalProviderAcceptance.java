package io.github.rivomesh.cdc;

import io.github.rivomesh.api.SourcePosition;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

/** Runs in separate JVMs against the same PostgreSQL database before and after the upgrade. */
public final class PostgresqlJournalProviderAcceptance {
    private static final String PIPELINE = "pg-journal-provider";
    private static final String GENERATION = "stage-three-generation";
    private static final String FINGERPRINT = Codec.sha256("existing-config-v1");

    private static SourceTransaction transaction(int ordinal) {
        var result = new SourceTransaction();
        result.id = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:" + ordinal;
        result.streamGeneration = GENERATION;
        result.position = new SourcePosition(1, "MYSQL", "source",
                Map.of("gtidSet", "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-" + ordinal));
        var change = new Change();
        change.eventId = result.id + ":0";
        change.tableId = "test-table";
        change.operation = Change.Operation.INSERT;
        change.after = List.of(Cell.value("row-" + ordinal));
        result.changes.add(change);
        return result;
    }

    private static void require(boolean found, String message) {
        if (!found) throw new AssertionError(message);
    }

    private static void execute(JdbcJournal journal, String statement) throws Exception {
        try (var connection = journal.connect(); var sql = connection.createStatement()) {
            sql.execute(statement);
        }
    }

    private static long count(JdbcJournal journal, String statement) throws Exception {
        try (var connection = journal.connect(); var sql = connection.createStatement();
             var rows = sql.executeQuery(statement)) {
            require(rows.next(), "Count returned no result");
            return rows.getLong(1);
        }
    }

    private static void seed(JdbcJournal journal, Path state) throws Exception {
        var old = journal.claim("legacy-worker", 300_000);
        require(journal.append(old, transaction(1)) == 1, "first legacy append");
        require(journal.append(old, transaction(2)) == 2, "second legacy append");
        journal.acknowledge(old, "fast", 1);
        journal.acknowledge(old, "fast", 2);
        require(journal.collect(old, 10) == 0, "legacy GC erased slow history");
        Files.writeString(state, Long.toString(old.epoch));
    }

    private static void verify(JdbcJournal journal, Path state) throws Exception {
        var old = new Journal.Lease("legacy-worker", Long.parseLong(Files.readString(state)));
        try {
            journal.claim("new-worker", 300_000);
            throw new AssertionError("live old lease was stolen");
        } catch (JdbcJournal.Busy expected) { }
        execute(journal, "UPDATE " + journal.table("job") + " SET lease_until=0");
        var lease = journal.claim("new-worker", 300_000);
        require(lease.epoch > old.epoch, "takeover did not advance epoch");
        try {
            journal.append(old, transaction(3));
            throw new AssertionError("old writer appended after takeover");
        } catch (JdbcJournal.Fenced expected) { }
        try {
            journal.acknowledge(old, "slow", 1);
            throw new AssertionError("old writer advanced a subscriber");
        } catch (JdbcJournal.Fenced expected) { }

        require(transaction(2).position.equals(journal.captured()), "legacy capture position changed");
        require(GENERATION.equals(journal.status().get("generation")), "legacy generation changed");
        require(journal.read("fast", 10).isEmpty(), "fast subscriber was replayed");
        require(journal.read("slow", 10).stream().map(record -> record.sequence).toList().equals(List.of(1L, 2L)),
                "slow subscriber lost history");
        require(journal.collect(lease, 10) == 0, "GC ignored lagging subscriber");

        String job = journal.table("job");
        execute(journal, "ALTER TABLE " + job + " ADD CONSTRAINT refuse_update CHECK (next_seq <= 3)");
        try {
            journal.append(lease, transaction(3));
            throw new AssertionError("capture unexpectedly committed");
        } catch (SQLException expected) {
            require("23514".equals(expected.getSQLState()), "unexpected PostgreSQL SQLSTATE");
        }
        for (String table : List.of("log", "receipt"))
            require(count(journal, "SELECT count(*) FROM " + journal.table(table)) == 2,
                    "failed capture left a log record or receipt");
        require(transaction(2).position.equals(journal.captured()), "failed commit moved the position");
        execute(journal, "ALTER TABLE " + job + " DROP CONSTRAINT refuse_update");
        require(journal.append(lease, transaction(3)) == 3, "retry changed source order");
        require(journal.append(lease, transaction(3)) == 3, "duplicate capture allocated a sequence");
        require(transaction(3).position.equals(journal.captured()), "retry lost capture position");

        journal.acknowledge(lease, "fast", 3);
        journal.acknowledge(lease, "slow", 1);
        require(journal.collect(lease, 10) == 1, "GC failed to respect minimum subscriber cursor");
        require(journal.append(lease, transaction(1)) == 1, "GC lost durable deduplication identity");
        journal.release(lease);
    }

    public static void main(String[] args) throws Exception {
        var settings = new JdbcJournal.Settings();
        settings.driver = "org.postgresql.Driver";
        settings.product = TargetProduct.fromName("POSTGRESQL");
        settings.url = args[1];
        settings.username = "postgres";
        settings.password = System.getenv("RIVOMESH_JOURNAL_FIXTURE_PASSWORD");
        settings.pipelineId = PIPELINE;
        settings.namespace = "stage3_journal";
        if ("seed".equals(args[0])) {
            try (var journal = new JdbcJournal(settings)) {
                journal.initialize(FINGERPRINT, GENERATION, List.of("fast", "slow"));
                seed(journal, Path.of(args[2]));
            }
        } else {
            var observed = JdbcJournal.inspectExternal(settings);
            require("POSTGRESQL_RELATIONAL_JOURNAL_V1".equals(observed.get("storageProfile")), "missing storage profile");
            try (var journal = new JdbcJournal(settings)) {
                journal.initialize(FINGERPRINT, GENERATION, List.of("fast", "slow"));
                verify(journal, Path.of(args[2]));
            }
            try (var journal = new JdbcJournal(settings)) {
                journal.initialize(FINGERPRINT, GENERATION, List.of("fast", "slow"));
                require(journal.read("fast", 10).isEmpty(), "reopened fast cursor changed");
                require(journal.read("slow", 10).stream().map(record -> record.sequence).toList().equals(List.of(2L, 3L)),
                        "reopened slow cursor changed");
                require(transaction(3).position.equals(journal.captured()), "reopened capture position changed");
                var lease = journal.claim("reopened-worker", 300_000);
                journal.acknowledge(lease, "slow", 2);
                journal.acknowledge(lease, "slow", 3);
                require(journal.collect(lease, 10) == 2, "fully acknowledged history was not collected");
                require(journal.append(lease, transaction(3)) == 3, "reopened process duplicated a committed record");
            }
            System.out.println("POSTGRESQL_EXTERNAL_JOURNAL_RESUMED: atomic append, old lease fenced, independent cursors, GC, dedup");
        }
    }
}
