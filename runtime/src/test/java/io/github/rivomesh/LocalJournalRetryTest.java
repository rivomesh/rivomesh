package io.github.rivomesh;

import io.github.rivomesh.cdc.PipelineFailure;
import org.h2.api.ErrorCode;
import org.h2.message.DbException;
import org.junit.jupiter.api.Test;

import static io.github.rivomesh.cdc.PipelineFailure.Phase.JOURNAL_ACK;
import static io.github.rivomesh.cdc.PipelineFailure.Phase.JOURNAL_STORAGE;
import static io.github.rivomesh.cdc.PipelineFailure.Phase.SOURCE_READ;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LocalJournalRetryTest {
    @Test
    void reconnectsAfterARealH2DriverReportsAClosedConnectionInTheJournal() {
        var cause = DbException.get(ErrorCode.CONNECTION_BROKEN_1, "closed").getSQLException();
        var failure = new PipelineFailure(JOURNAL_ACK, cause);
        assertTrue(PipelineEngine.canRetry(failure, JOURNAL_ACK, true));
        assertFalse(PipelineEngine.canRetry(failure, JOURNAL_ACK, false));
        assertFalse(PipelineEngine.canRetry(failure, SOURCE_READ, true));
    }

    @Test
    void preservesManualRecoveryForInvalidOrCorruptJournals() {
        var corruption = DbException.get(ErrorCode.FILE_CORRUPTED_1, "journal").getSQLException();
        assertFalse(PipelineEngine.canRetry(new PipelineFailure(JOURNAL_STORAGE, corruption), JOURNAL_STORAGE, true));
        assertFalse(PipelineEngine.canRetry(new IllegalStateException("JOURNAL_IDENTITY_MISMATCH"), JOURNAL_STORAGE, true));
    }
}
