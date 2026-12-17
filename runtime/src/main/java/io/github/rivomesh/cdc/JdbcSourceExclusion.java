package io.github.rivomesh.cdc;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.api.SourceExclusionLedger;
import io.github.rivomesh.recovery.CaptureExclusionPlan;
import io.github.rivomesh.SourceCaptureRecovery;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Commits a source checkpoint and explicit gap receipt in one journal transaction. */
public final class JdbcSourceExclusion {
    private JdbcSourceExclusion() {}

    static void verify(JdbcJournal journal, Connection c) throws SQLException {
        try (PreparedStatement p = c.prepareStatement("SELECT operation_id FROM " + journal.table("source_exclusion")
                + " WHERE pipeline_id=?"+journal.limit("1"))) {
            p.setString(1, journal.settings.pipelineId);
            try (ResultSet rows = p.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("CAPTURE_EXCLUSION_LEDGER_LOST");
            }
        } catch (SQLException failure) {
            if (missingTable(failure)) throw new IllegalStateException("CAPTURE_EXCLUSION_LEDGER_LOST", failure);
            throw failure;
        }
        try (PreparedStatement p = c.prepareStatement("SELECT operation_id FROM " + journal.table("source_gap")
                + " WHERE pipeline_id=?"+journal.limit("1"))) {
            p.setString(1, journal.settings.pipelineId);
            try (ResultSet rows = p.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("CAPTURE_EXCLUSION_LEDGER_LOST");
            }
        } catch (SQLException failure) {
            if (missingTable(failure)) throw new IllegalStateException("CAPTURE_EXCLUSION_LEDGER_LOST", failure);
            throw failure;
        }
        verifyTransactional(journal, c);
    }

    private static void verifyTransactional(JdbcJournal journal, Connection c) throws SQLException {
        journal.requireCatalogTables(c, java.util.List.of("job", "source_exclusion", "source_gap"),
                "CAPTURE_EXCLUSION_LEDGER_NOT_TRANSACTIONAL", "CAPTURE_EXCLUSION_LEDGER_LOST");
    }

    private static boolean missingTable(SQLException failure) {
        String state = failure.getSQLState();
        return "42P01".equals(state) || "42S02".equals(state)
                || "42102".equals(state) || "42104".equals(state) || failure.getErrorCode() == 1146;
    }

    private static void ensure(JdbcJournal journal, Connection c) throws SQLException {
        journal.ddl(c, "CREATE TABLE IF NOT EXISTS " + journal.table("source_exclusion")
                + " (pipeline_id VARCHAR(128) NOT NULL,operation_id VARCHAR(128) NOT NULL,"
                + " transaction_id VARCHAR(128) NOT NULL,approval_hash VARCHAR(64) NOT NULL,"
                + " receipt_hash VARCHAR(64) NOT NULL,receipt " + journal.text() + " NOT NULL,"
                + " PRIMARY KEY(pipeline_id,operation_id),UNIQUE(pipeline_id,transaction_id))");
        journal.ddl(c, "CREATE TABLE IF NOT EXISTS " + journal.table("source_gap")
                + " (pipeline_id VARCHAR(128) NOT NULL,subscription_id VARCHAR(128) NOT NULL,"
                + " after_seq BIGINT NOT NULL,operation_id VARCHAR(128) NOT NULL,receipt_hash VARCHAR(64) NOT NULL,"
                + " PRIMARY KEY(pipeline_id,subscription_id,after_seq,operation_id))");
    }

    static Map<String,Object> receipt(JdbcJournal journal, Connection c, String operation, String approvalHash)
            throws SQLException {
        try (PreparedStatement p = c.prepareStatement("SELECT approval_hash,receipt_hash,receipt FROM "
                + journal.table("source_exclusion") + " WHERE pipeline_id=? AND operation_id=?")) {
            p.setString(1, journal.settings.pipelineId);
            p.setString(2, operation);
            try (ResultSet rows = p.executeQuery()) {
                if (!rows.next()) return null;
                if (!approvalHash.equals(rows.getString(1)))
                    throw new IllegalStateException("CAPTURE_EXCLUSION_REQUEST_CONFLICT");
                return decodeReceipt(operation,rows.getString(3),rows.getString(2));
            }
        }
    }

    static Map<String,Object> page(JdbcJournal journal, Connection c, String after, int limit) throws SQLException {
        List<Map<String,Object>> receipts = new ArrayList<>();
        String next = null;
        try (PreparedStatement p = c.prepareStatement("SELECT operation_id,receipt,receipt_hash FROM "
                + journal.table("source_exclusion") + " WHERE pipeline_id=? AND operation_id>?"
                + " ORDER BY operation_id"+journal.limit("?"))) {
            p.setString(1,journal.settings.pipelineId);
            p.setString(2,after);
            p.setInt(3,limit+1);
            try (ResultSet rows = p.executeQuery()) {
                while (rows.next()) {
                    if (receipts.size()==limit) {
                        next=(String)receipts.get(limit-1).get("operationId");
                        break;
                    }
                    receipts.add(decodeReceipt(rows.getString(1),rows.getString(2),rows.getString(3)));
                }
            }
        }
        Map<String,Object> result = new LinkedHashMap<>();
        result.put("exclusions",receipts);
        result.put("nextCursor",next);
        return result;
    }

    private static Map<String,Object> decodeReceipt(String operation, String payload, String receiptHash) {
        if (payload==null || payload.length()>1024*1024 || !Codec.sha256(payload).equals(receiptHash))
            throw new IllegalStateException("CAPTURE_EXCLUSION_RECEIPT_CHANGED");
        @SuppressWarnings("unchecked") Map<String,Object> result = Codec.decode(payload,Map.class);
        if (!operation.equals(result.get("operationId"))
                || !"CAPTURE_TRANSACTION_EXCLUDED".equals(result.get("code"))
                && !SourceCaptureRecovery.exclusionReceiptCode(Objects.toString(result.get("code"), "")))
            throw new IllegalStateException("CAPTURE_EXCLUSION_RECEIPT_CHANGED");
        return result;
    }

    /** A checked view of product approval receipts on the caller's journal connection. */
    public static final class Receipts implements SourceExclusionLedger.Receipts {
        private final JdbcJournal journal;
        private final Connection connection;

        Receipts(JdbcJournal journal, Connection connection) {
            this.journal = journal;
            this.connection = connection;
        }

        @Override public Map<String, Object> latest(String prefix) throws SQLException {
            try (var query = query(prefix, " DESC" + journal.limit("1")); var rows = query.executeQuery()) {
                return rows.next() ? decodeReceipt(rows.getString(1), rows.getString(2), rows.getString(3)) : null;
            }
        }

        @Override public void forEach(String prefix, java.util.function.Consumer<Map<String, Object>> consumer) throws SQLException {
            try (var query = query(prefix, ""); var rows = query.executeQuery()) {
                while (rows.next()) consumer.accept(decodeReceipt(rows.getString(1), rows.getString(2), rows.getString(3)));
            }
        }

        private PreparedStatement query(String prefix, String order) throws SQLException {
            var query = connection.prepareStatement("SELECT operation_id,receipt,receipt_hash FROM "
                    + journal.table("source_exclusion") + " WHERE pipeline_id=? AND transaction_id LIKE ? ORDER BY transaction_id" + order);
            try {
                query.setString(1, journal.settings.pipelineId);
                query.setString(2, prefix + "%");
                return query;
            } catch (SQLException failure) {
                try { query.close(); } catch (SQLException cleanup) { failure.addSuppressed(cleanup); }
                throw failure;
            }
        }
    }

    @FunctionalInterface
    interface ReceiptRead<T> {
        T read(Receipts receipts) throws SQLException;
    }

    static <T> T observe(JdbcJournal journal, T empty, ReceiptRead<T> read) throws SQLException {
        try (var connection = journal.connect()) {
            connection.setTransactionIsolation(journal.consistentReadIsolation());
            connection.setAutoCommit(false);
            if (!JdbcJournal.hasSourceExclusions((int) journal.readJob(connection).get("format"))) return empty;
            verify(journal, connection);
            return read.read(new Receipts(journal, connection));
        }
    }

    public static SourceExclusionLedger ledger(JdbcJournal journal) {
        return new SourceExclusionLedger() {
            @Override public <T> T observe(T empty, SourceExclusionLedger.ReceiptRead<T> read) throws SQLException {
                return JdbcSourceExclusion.observe(journal, empty, read::read);
            }

            @Override public Map<String, Object> approve(Decision decision, SourceExclusionLedger.Approval approval,
                                                         java.util.concurrent.Callable<Void> authorize) throws Exception {
                return commit(journal, decision.operation(), decision.approvalHash(), decision.actor(), decision.reason(),
                        authorize, (connection, job) -> verify(journal, connection, job, approval),
                        new LinkedHashMap<>(decision.evidence()), decision.receiptKey(), decision.afterSequence(),
                        decision.errorGeneration(), decision.subscriptions(), decision.checkpoint(), true);
            }
        };
    }

    private static void verify(JdbcJournal journal, Connection connection, Map<String, Object> job,
                               SourceExclusionLedger.Approval approval) throws Exception {
        approval.verify(new SourceExclusionLedger.FencedCut() {
            @Override public String pipeline() { return journal.settings.pipelineId; }
            @Override public String generation() { return (String) job.get("generation"); }
            @Override public long epoch() { return (long) job.get("epoch"); }
            @Override public long errorGeneration() { return (long) job.get("errorGeneration"); }
            @Override public long sequence() { return (long) job.get("next") - 1; }
            @Override public String state() { return (String) job.get("state"); }
            @Override public String errorCode() { return (String) job.get("errorCode"); }
            @Override public String phase() throws SQLException {
                return journal.pipelineFailurePhase(connection, errorGeneration());
            }
            @Override public SourcePosition checkpoint() {
                return job.get("captured") instanceof String captured ? JdbcJournal.decodePosition(captured) : null;
            }
            @Override public boolean captureLeaseHeld() throws SQLException {
                return job.get("owner") != null && (long) job.get("lease") > journal.now(connection);
            }
        });
        if (JdbcJournal.hasTargetGaps((int) job.get("format"))) JdbcSkipJournal.requireNoPending(journal, connection, null);
    }

    static Map<String,Object> commit(JdbcJournal journal, CaptureExclusionPlan plan, SourcePosition after,
                                     String operation, String approvalHash, String actor, String reason,
                                     java.util.concurrent.Callable<Void> authorize) throws Exception {
        var resolution = new LinkedHashMap<>(plan.summary());
        resolution.put("code", "CAPTURE_TRANSACTION_EXCLUDED");
        return commit(journal, operation, approvalHash, actor, reason, authorize,
                (connection, job) -> journal.requireCaptureExclusion(connection, job, plan),
                resolution, plan.transactionId, plan.afterSequence, plan.errorGeneration,
                plan.affectedSubscriptions.keySet(), after, false);
    }

    @FunctionalInterface
    interface Approval {
        void verify(Connection connection, Map<String,Object> job) throws Exception;
    }

    static Map<String,Object> commit(JdbcJournal journal, String operation, String approvalHash, String actor,
            String reason, java.util.concurrent.Callable<Void> authorize, Approval approval,
            Map<String,Object> resolution, String exclusionKey, long afterSequence, long errorGeneration,
            Iterable<String> subscriptions, SourcePosition after, boolean resume) throws Exception {
        try (Connection c = journal.connect()) {
            c.setAutoCommit(false);
            Map<String,Object> job = journal.locked(c);
            if (!JdbcJournal.hasSourceExclusions((int) job.get("format"))) {
                approval.verify(c, job);
                c.rollback();
                c.setAutoCommit(true);
                ensure(journal, c);
                verifyTransactional(journal, c);
                c.setAutoCommit(false);
                job = journal.locked(c);
            }
            if (JdbcJournal.hasSourceExclusions((int) job.get("format"))) {
                verify(journal, c);
                Map<String,Object> existing = receipt(journal, c, operation, approvalHash);
                if (existing != null) {
                    authorize.call();
                    c.rollback();
                    return existing;
                }
            }
            approval.verify(c, job);
            // Persist the excluded interval without creating an applied transaction or moving any destination ACK.
            String pipeline = journal.settings.pipelineId;
            long newErrorGeneration = Math.addExact(errorGeneration, 1);
            resolution.put("operationId", operation);
            resolution.put("actor", actor);
            resolution.put("reason", reason);
            resolution.put("captureErrorGeneration", newErrorGeneration);
            String payload = Codec.encode(resolution);
            if (payload.length()>1024*1024) throw new IllegalStateException("CAPTURE_EXCLUSION_RECEIPT_TOO_LARGE");
            String digest = Codec.sha256(payload);
            JdbcJournal.execute(c, "INSERT INTO " + journal.table("source_exclusion")
                    + " (pipeline_id,operation_id,transaction_id,approval_hash,receipt_hash,receipt) VALUES (?,?,?,?,?,?)",
                    pipeline, operation, exclusionKey, approvalHash, digest, payload);
            for (String subscription : subscriptions) {
                JdbcJournal.execute(c, "INSERT INTO " + journal.table("source_gap")
                        + " (pipeline_id,subscription_id,after_seq,operation_id,receipt_hash) VALUES (?,?,?,?,?)",
                        pipeline, subscription, afterSequence, operation, digest);
            }
            int format = JdbcJournal.withSourceExclusions((int) job.get("format"));
            JdbcJournal.execute(c, "UPDATE " + journal.table("job")
                    + " SET captured=?,format_version=?,run_state=?,error_generation=?,"
                    + " error_code=?,epoch=epoch+1,owner=NULL,lease_until=0 WHERE pipeline_id=?",
                    after == null ? null : Codec.encode(after), format, resume ? "RUNNING" : "PAUSED", newErrorGeneration,
                    resume ? null : "CAPTURE_TRANSACTION_EXCLUDED", pipeline);
            authorize.call();
            c.commit();
            return resolution;
        }
    }

    static boolean onlyBaseline(JdbcJournal journal, Connection c, String subscription,
            java.util.function.BiPredicate<String,Map<String,Object>> baseline) throws SQLException {
        // Check every exclusion, including later gaps that the earliest-gap summary cannot show.
        try (var query = c.prepareStatement("SELECT g.after_seq,g.operation_id,g.receipt_hash,r.transaction_id,r.receipt,r.receipt_hash FROM "
                + journal.table("source_gap")+" g LEFT JOIN "+journal.table("source_exclusion")+" r"
                + " ON r.pipeline_id=g.pipeline_id AND r.operation_id=g.operation_id"
                + " WHERE g.pipeline_id=? AND g.subscription_id=? ORDER BY g.operation_id")) {
            query.setString(1,journal.settings.pipelineId);
            query.setString(2,subscription);
            try (var rows=query.executeQuery()) {
                boolean found=false;
                while (rows.next()) {
                    if (rows.getLong(1)!=0 || !rows.getString(3).equals(rows.getString(6))) return false;
                    var receipt=decodeReceipt(rows.getString(2),rows.getString(5),rows.getString(6));
                    if (!(receipt.get("affectedSubscriptions") instanceof List<?> ids) || !ids.contains(subscription)
                            || !baseline.test(rows.getString(4),receipt)) return false;
                    found=true;
                }
                return found;
            }
        }
    }

    static Long firstGap(JdbcJournal journal, Connection c, String subscription) throws SQLException {
        try (PreparedStatement p = c.prepareStatement("SELECT gap.after_seq,gap.receipt_hash,receipt.receipt_hash FROM "
                + journal.table("source_gap") + " gap LEFT JOIN " + journal.table("source_exclusion") + " receipt"
                + " ON receipt.pipeline_id=gap.pipeline_id AND receipt.operation_id=gap.operation_id"
                + " WHERE gap.pipeline_id=? AND gap.subscription_id=? ORDER BY gap.after_seq,gap.operation_id"+journal.limit("1"))) {
            p.setString(1, journal.settings.pipelineId);
            p.setString(2, subscription);
            try (ResultSet rows = p.executeQuery()) {
                if (!rows.next()) return null;
                long sequence = rows.getLong(1);
                if (sequence < 0 || !Objects.equals(rows.getString(2),rows.getString(3)))
                    throw new IllegalStateException("CAPTURE_EXCLUSION_RECEIPT_CHANGED");
                return sequence;
            }
        } catch (SQLException failure) {
            if (missingTable(failure)) throw new IllegalStateException("CAPTURE_EXCLUSION_LEDGER_LOST", failure);
            throw failure;
        }
    }

    static void requireNotExcluded(JdbcJournal journal, Connection c, String transactionId) throws SQLException {
        try (PreparedStatement p = c.prepareStatement("SELECT operation_id FROM " + journal.table("source_exclusion")
                + " WHERE pipeline_id=? AND transaction_id=?")) {
            p.setString(1, journal.settings.pipelineId);
            p.setString(2, transactionId);
            try (ResultSet rows = p.executeQuery()) {
                if (rows.next()) throw new IllegalStateException("CAPTURE_EXCLUDED_TRANSACTION_REAPPEARED");
            }
        }
    }
}
