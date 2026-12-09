package io.github.rivomesh.api;

import io.github.rivomesh.cdc.Journal;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.util.List;
import java.util.Map;

/** Product-owned approval and restore of an exact retained source operation. */
public interface SourceRecoveryApprovalProvider {
    record Profile(String action, String errorPrefix, String unsupportedCode, String approvedCode,
                   boolean archivedColumn, String requestIdPattern, String invalidApprovalCode, String reviewReportFlag) {
        public Profile(String action, String errorPrefix, String unsupportedCode, String approvedCode) {
            this(action, errorPrefix, unsupportedCode, approvedCode, false,
                    "[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}", errorPrefix + "_APPROVAL_INVALID", null);
        }
    }

    record ColumnCut(String relation, String nativeCutSha256) {}

    interface ColumnTargets {
        Map<String, ColumnCut> cuts();
        void apply() throws Exception;
    }

    interface ReadContext {
        Connection connection();
        String pipelineId();
        String fingerprint();
        String table(String name);
        void requirePhysicalEvidenceTable(String name) throws Exception;
        default boolean receiptExists(String name) throws Exception {
            throw new UnsupportedOperationException("SOURCE_RECOVERY_RECEIPT_UNAVAILABLE");
        }
    }

    interface ApprovalContext extends ReadContext {
        String sourceDatabase();
        Map<String, Object> lockedJob() throws Exception;
        Map<String, Object> failureEvidence(String failureCode, long errorGeneration, SourcePosition checkpoint)
                throws Exception;
        void requireDrained(long sequence, Map<String, Object> job, String errorPrefix) throws Exception;
        List<TableSchema> currentSchemas() throws Exception;
        Journal.SnapshotState snapshot(String tableId) throws Exception;
        Map<String, Map<String, String>> reviewTruncateTargets(Map<TableSchema, Journal.SnapshotState> snapshots,
                long sequence, String generation, boolean sourceRestartsIdentity, String errorPrefix) throws Exception;
        default void beginRecovery() throws Exception {}
        default ArchivedSourceRecovery.ColumnChange archivedColumn(long errorGeneration, String generation,
                SourcePosition checkpoint, Object event) throws Exception {
            throw new UnsupportedOperationException("SOURCE_ARCHIVE_REVIEW_UNSUPPORTED");
        }
        default ColumnTargets reviewColumnTargets(TableSchema before, TableSchema after, Journal.SnapshotState snapshot,
                long sequence, String generation, boolean applying, String errorPrefix) throws Exception {
            throw new UnsupportedOperationException("SOURCE_DDL_COLUMN_REPLAY_UNSUPPORTED");
        }
        void requireSafeDdlSession(String errorPrefix) throws Exception;
        void executeDdl(String statement) throws Exception;
        void verifyDeadline();
    }

    Profile profile();

    Map<String, Object> operate(ApprovalContext context, long errorGeneration,
                               String digest, String requestId, Runnable authorize) throws Exception;

    void restore(ReadContext context, SourceAdapter source, SourcePosition checkpoint, String generation) throws Exception;
}
