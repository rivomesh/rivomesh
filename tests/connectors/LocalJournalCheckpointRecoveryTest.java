package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.SourcePosition;
import org.h2.engine.SessionLocal;
import org.h2.jdbc.JdbcConnection;
import org.h2.mvstore.db.LobStorageMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.zip.ZipFile;

import static org.junit.jupiter.api.Assertions.*;

final class LocalJournalCheckpointRecoveryTest {
    private static final String TRANSACTION = "gaussdb-sql:0/20";
    private static final String HASH = "a".repeat(64);
    private static final SourcePosition BASELINE = new SourcePosition(1,"GAUSSDB","source",Map.of("lsn","0/10"));
    private static final SourcePosition CAPTURED = new SourcePosition(1,"GAUSSDB","source",Map.of("lsn","0/20"));

    @TempDir Path directory;

    @Test void restoresTheCheckpointAndPreservesTheCommitSequenceAndOriginalBackup() throws Exception {
        var config = config();
        try (var journal = damagedJournal(config, false)) {
            assertTrue(LocalJournalCheckpointRecovery.recover(config, journal, boundary -> {
                assertEquals(1, boundary.sequence());
                assertEquals("generation", boundary.generation());
                assertEquals(BASELINE, boundary.baseline());
                boundary.requireReceipt(receipt(HASH));
                return CAPTURED;
            }, () -> false));
            assertEquals(CAPTURED, journal.captured());
            assertEquals(1L, journal.status().get("lastSequence"));
            assertEquals(1L, journal.subscriptions().getFirst().acknowledged);
            var lease = journal.claim("next-worker", 5000, config.fingerprint());
            journal.release(lease);

            assertFalse(LocalJournalCheckpointRecovery.recover(config, journal,
                    boundary -> fail("An intact checkpoint should not be replaced"), () -> false));
            try (var files = Files.list(directory)) {
                var archives = files.filter(p -> p.toString().endsWith(".zip")).toList();
                assertEquals(1, archives.size());
                try (var backup = new ZipFile(archives.getFirst().toFile())) {
                    assertNotNull(backup.getEntry("rivomesh.mv.db"));
                }
            }
        }
    }

    @Test void refusesToRepairIfTheTargetReceiptDiffers() throws Exception {
        var config = config();
        try (var journal = damagedJournal(config, false)) {
            assertEquals(LocalJournalCheckpointRecovery.UNVERIFIED, assertThrows(IllegalStateException.class,
                    () -> LocalJournalCheckpointRecovery.recover(config, journal, boundary -> {
                        boundary.requireReceipt(receipt("b".repeat(64)));
                        return CAPTURED;
                    }, () -> false)).getMessage());
            assertTrue(LocalJournalCheckpointRecovery.missingLob(assertThrows(SQLException.class, journal::captured)));
            try (var files = Files.list(directory)) {
                assertTrue(files.noneMatch(p -> p.toString().endsWith(".zip")));
            }
        }
    }

    @Test void doesNotTryRemoteVerificationWhileAnotherWorkerHasAnActiveLease() throws Exception {
        var config = config();
        try (var journal = damagedJournal(config, true)) {
            assertThrows(JdbcJournal.Busy.class, () -> LocalJournalCheckpointRecovery.recover(config, journal,
                    boundary -> fail("An active worker still holds the lease"), () -> false));
            assertTrue(LocalJournalCheckpointRecovery.missingLob(assertThrows(SQLException.class, journal::captured)));
        }
    }

    private PipelineConfig config() {
        var config = new PipelineConfig();
        config.pipelineId = "journal-recovery";
        config.journal.mode = "LOCAL";
        config.journal.path = directory.toString();
        var target = new PipelineConfig.Target();
        target.id = "target";
        target.product = TargetProduct.PROVIDED_JDBC;
        target.mappings.put("source", "destination");
        config.targets.add(target);
        return config;
    }

    private JdbcJournal damagedJournal(PipelineConfig config, boolean activeLease) throws Exception {
        var settings = config.journalSettings();
        settings.url = "jdbc:h2:file:" + directory.resolve("rivomesh") + ";TRACE_LEVEL_FILE=0;WRITE_DELAY=0";
        var journal = new JdbcJournal(settings);
        journal.initialize(config.fingerprint(), "generation", List.of("target"));
        var table = new TableSchema();
        table.id = "orders";
        table.database = "source";
        table.name = "orders";
        var column = new TableSchema.Column();
        column.name = "id";
        column.type = TableSchema.Type.INT64;
        table.columns.add(column);
        var schema = Codec.encode(table);
        try (var db = journal.connect()) {
            JdbcJournal.execute(db, "INSERT INTO " + journal.table("schema") + " VALUES (?, ?, 1, ?, ?)",
                    config.pipelineId, table.id, schema, Codec.sha256(schema));
            JdbcJournal.execute(db, "INSERT INTO " + journal.table("snapshot") + " VALUES (?, 'source', ?, ?, 1, 1, ?, 'COMPLETE', 1, 1, 0)",
                    config.pipelineId, table.id, "snapshot", Codec.encode(BASELINE));
            JdbcJournal.execute(db, "INSERT INTO " + journal.table("snapshot_ack") + " VALUES (?, 'source', ?, 'target', ?)",
                    config.pipelineId, table.id, "snapshot");
            JdbcJournal.execute(db, "INSERT INTO " + journal.table("receipt") + " VALUES (?, ?, 1, ?)",
                    config.pipelineId, TRANSACTION, HASH);
            JdbcJournal.execute(db, "UPDATE " + journal.table("subscription") + " SET acknowledged=1 WHERE pipeline_id=?", config.pipelineId);

            var session = (SessionLocal) db.unwrap(JdbcConnection.class).getSession();
            var lobMap = LobStorageMap.openLobMap(session.getDatabase().getStore().getTransactionStore());
            var previous = new HashSet<>(lobMap.keySet());
            JdbcJournal.execute(db, "UPDATE " + journal.table("job")
                            + " SET next_seq=2,normalized_seq=1,captured=?,owner=?,lease_until=? WHERE pipeline_id=?",
                    Codec.encode(new SourcePosition(1,"GAUSSDB","source",Map.of("lsn","0/20","padding","x".repeat(1024)))),
                    activeLease ? "other-worker" : null, activeLease ? journal.now(db) + 60_000 : 0, config.pipelineId);
            var added = new HashSet<>(lobMap.keySet());
            added.removeAll(previous);
            assertEquals(1, added.size());
            lobMap.remove(added.iterator().next());
        }
        assertTrue(LocalJournalCheckpointRecovery.missingLob(assertThrows(SQLException.class, journal::captured)));
        return journal;
    }

    private static SinkAdapter.Checkpoint receipt(String hash) {
        var receipt = new SinkAdapter.Checkpoint();
        receipt.sequence = 1;
        receipt.transactionId = TRANSACTION;
        receipt.transactionHash = hash;
        return receipt;
    }
}
