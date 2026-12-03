package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.SourcePosition;

import java.nio.channels.FileChannel;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.Set;
import java.util.function.BooleanSupplier;

/** Repairs a missing H2 checkpoint LOB using an independently confirmed, fully delivered commit. */
public final class LocalJournalCheckpointRecovery {
    public static final String DAMAGED = "LOCAL_JOURNAL_CHECKPOINT_DAMAGED";
    public static final String UNVERIFIED = "LOCAL_JOURNAL_RECOVERY_UNVERIFIED";
    public static final String RECOVERED = "LOCAL_JOURNAL_CHECKPOINT_RECOVERED";

    @FunctionalInterface
    public interface BoundaryVerifier {
        SourcePosition verify(Boundary boundary) throws Exception;
    }

    public record Boundary(long sequence, String generation, String transactionId, String hash, SourcePosition baseline) {
        public void requireReceipt(SinkAdapter.Checkpoint receipt) {
            require(receipt.sequence == sequence && transactionId.equals(receipt.transactionId)
                    && hash.equals(receipt.transactionHash) && receipt.skipOperation == null);
        }
    }

    private record Commit(long sequence, String generation, String transactionId, String hash) {}

    private LocalJournalCheckpointRecovery() {}

    public static boolean missingLob(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (!(cause instanceof SQLException sql) || sql.getErrorCode() != org.h2.api.ErrorCode.GENERAL_ERROR_1
                    || !sql.getClass().getName().startsWith("org.h2.") || !"HY000".equals(sql.getSQLState())) continue;
            // AUTO_SERVER serializes the H2 exception message across JVMs without its original cause.
            if (sql.getMessage() != null && sql.getMessage().contains("java.lang.NullPointerException: Cannot read field")
                    && sql.getMessage().contains("streamStoreId")) return true;
            for (Throwable detail = sql.getCause(); detail != null; detail = detail.getCause()) {
                if (detail instanceof NullPointerException && detail.getMessage() != null
                        && detail.getMessage().contains("streamStoreId")) {
                    for (StackTraceElement frame : detail.getStackTrace()) {
                        if (frame.getClassName().equals("org.h2.mvstore.db.LobStorageMap")) return true;
                    }
                }
            }
        }
        return false;
    }

    public static boolean recover(PipelineConfig config, JdbcJournal journal, BoundaryVerifier verifier,
                                  BooleanSupplier stopping) throws Exception {
        if (!LocalJournalNamespaceMigration.supportsManaged(config) || config.targets.size() != 1
                || config.targets.getFirst().product != TargetProduct.POSTGRESQL
                || config.targets.getFirst().effectiveSyncMode() != PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL)
            throw new IllegalStateException(UNVERIFIED);
        try (Connection db = journal.connect(); var control = db.createStatement()) {
            // H2 releases exclusive mode when this connection closes.
            control.execute("SET EXCLUSIVE 1");
            if (!damageConfirmed(journal, db)) return false;
            var target = config.targets.getFirst();
            Commit commit = lastCommit(config, journal, db, target.id);
            SourcePosition baseline = capturedSnapshot(journal, db, target.id);
            checkStopping(stopping);
            SourcePosition checkpoint = verifier.verify(new Boundary(commit.sequence(), commit.generation(),
                    commit.transactionId(), commit.hash(), baseline));
            checkpoint.requireSupportedFormat();

            checkStopping(stopping);
            Path backup = Files.createTempFile(config.localDirectory(), "before-checkpoint-recovery-", ".zip");
            retainBackup(journal, db, backup);

            checkStopping(stopping);
            db.setAutoCommit(false);
            try {
                require(JdbcJournal.execute(db, "UPDATE " + journal.table("job") + " SET captured=? WHERE pipeline_id=?",
                        Codec.encode(checkpoint), config.pipelineId) == 1);
                try (var query = db.prepareStatement("SELECT captured FROM " + journal.table("job")
                        + " WHERE pipeline_id=? FOR UPDATE")) {
                    query.setString(1, config.pipelineId);
                    try (var row = query.executeQuery()) {
                        require(row.next() && checkpoint.equals(Codec.decode(row.getString(1), SourcePosition.class)));
                    }
                }
                checkStopping(stopping);
                db.commit();
            } catch (Exception failure) {
                db.rollback();
                throw failure;
            }
            return true;
        }
    }

    private static boolean damageConfirmed(JdbcJournal journal, Connection db) throws SQLException {
        try (var query = db.prepareStatement("SELECT captured FROM " + journal.table("job") + " WHERE pipeline_id=?")) {
            query.setString(1, journal.settings.pipelineId);
            try (var row = query.executeQuery()) {
                require(row.next());
                if (row.getString(1) == null) throw new IllegalStateException(UNVERIFIED);
                return false;
            }
        } catch (SQLException failure) {
            if (!missingLob(failure)) throw failure;
            return true;
        }
    }

    private static Commit lastCommit(PipelineConfig config, JdbcJournal journal, Connection db, String target) throws SQLException {
        long sequence;
        String generation;
        try (var query = db.prepareStatement("SELECT next_seq,normalized_seq,pending_bytes,snapshot_bytes,generation,"
                + "fingerprint,run_state,owner,lease_until,format_version FROM " + journal.table("job") + " WHERE pipeline_id=?")) {
            query.setString(1, config.pipelineId);
            try (var job = query.executeQuery()) {
                require(job.next());
                sequence = job.getLong(1) - 1;
                generation = job.getString(5);
                require(sequence > 0 && sequence == job.getLong(2) && job.getLong(3) == 0 && job.getLong(4) == 0
                        && config.fingerprint().equals(job.getString(6)) && "RUNNING".equals(job.getString(7))
                        && job.getInt(10) == 3);
                if (job.getString(8) != null && job.getLong(9) > journal.now(db)) throw new JdbcJournal.Busy();
            }
        }

        var subscriptions = journal.subscriptions(db);
        require(subscriptions.size() == 1);
        var sub = subscriptions.getFirst();
        require(target.equals(sub.id) && sub.acknowledged == sequence && "RUNNING".equals(sub.state));
        try (var query = db.prepareStatement("SELECT transaction_id,payload_hash FROM " + journal.table("receipt")
                + " WHERE pipeline_id=? AND stream_seq=?")) {
            query.setString(1, config.pipelineId);
            query.setLong(2, sequence);
            try (var row = query.executeQuery()) {
                require(row.next());
                var commit = new Commit(sequence, generation, row.getString(1), row.getString(2));
                require(!row.next() && commit.hash().matches("[0-9a-f]{64}"));
                return commit;
            }
        }
    }

    private static SourcePosition capturedSnapshot(JdbcJournal journal, Connection db, String target) throws SQLException {
        Set<String> expected = new HashSet<>();
        for (var schema : journal.currentSchemas(db)) expected.add(schema.id);
        SourcePosition baseline = null;
        String sql = "SELECT s.table_id,s.baseline FROM " + journal.table("snapshot") + " s JOIN "
                + journal.table("snapshot_ack") + " a ON a.pipeline_id=s.pipeline_id AND a.snapshot_scope=s.snapshot_scope"
                + " AND a.table_id=s.table_id AND a.snapshot_id=s.snapshot_id WHERE s.pipeline_id=?"
                + " AND s.snapshot_scope='source' AND s.run_state='COMPLETE' AND a.subscription_id=?";
        try (var query = db.prepareStatement(sql)) {
            query.setString(1, journal.settings.pipelineId);
            query.setString(2, target);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    require(expected.remove(rows.getString(1)));
                    var position = Codec.decode(rows.getString(2), SourcePosition.class);
                    require(baseline == null || baseline.equals(position));
                    baseline = position;
                }
            }
        }
        require(baseline != null && expected.isEmpty());
        return baseline;
    }

    private static void retainBackup(JdbcJournal journal, Connection db, Path backup) throws Exception {
        try {
            journal.backupLocal(db, backup);
            try (var archive = FileChannel.open(backup, StandardOpenOption.WRITE)) {
                archive.force(true);
            }
            try (var directory = FileChannel.open(backup.getParent(), StandardOpenOption.READ)) {
                directory.force(true);
            } catch (AccessDeniedException | UnsupportedOperationException ignored) {
                // Some platforms cannot fsync directories.
            }
        } catch (Exception failure) {
            Files.deleteIfExists(backup);
            throw failure;
        }
    }

    private static void checkStopping(BooleanSupplier stopping) throws InterruptedException {
        if (stopping.getAsBoolean()) throw new InterruptedException("PIPELINE_STOPPED");
    }

    private static void require(boolean condition) {
        if (!condition) throw new IllegalStateException(UNVERIFIED);
    }
}
