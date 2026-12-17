package io.github.rivomesh.api;

import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;
import java.util.Collection;
import java.util.Map;

/** A capture source whose dedicated slot defines the initial position and snapshot cut. */
public interface SlotCaptureSource extends SourceAdapter {
    enum SnapshotBaseline {
        NONE,
        RETAINED,
        REPLACE_UNPUBLISHED
    }

    interface ApprovedRecovery {
        SourcePosition initialPosition() throws Exception;
        Collection<String> rowIdentityRisk() throws Exception;
    }

    void loadApprovedRecovery(boolean starting, ApprovedRecovery approved) throws Exception;
    SnapshotBaseline snapshotBaseline();
    boolean baselineIsPartOfTaskIdentity();
    SourcePosition configuredStart();
    void verifySnapshotCut() throws Exception;
    String missingSnapshotCode();
    boolean canReplayStructure();
    boolean retainedTable(TableSchema table);
    Map<String, Object> preflightEvidence() throws Exception;
    /** Read-only diagnostics only. Never used to authorize starting or resuming capture. */
    default Map<String,Object> inspectCheckpoint(SourcePosition captured, boolean live) throws Exception {
        return preflightEvidence();
    }
    /** Worker-only resume. A source may defer opening its reader while durable journal entries drain. */
    default void validateWorkerResume(SourcePosition captured, java.util.List<SourcePosition> dependencies) throws Exception {
        validateFailover(captured, dependencies);
    }
    void checkDraftPosition() throws Exception;
    SourcePosition confirmJournalRecoveryPosition(SourcePosition baseline, String transactionId) throws Exception;
}
