package io.github.rivomesh.api;

import java.sql.SQLException;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.function.Consumer;

/** Reads verified exclusion receipts and commits a source recovery decision under the journal fence. */
public interface SourceExclusionLedger {
    interface Receipts {
        Map<String, Object> latest(String prefix) throws SQLException;
        void forEach(String prefix, Consumer<Map<String, Object>> consumer) throws SQLException;
    }

    @FunctionalInterface
    interface ReceiptRead<T> {
        T read(Receipts receipts) throws SQLException;
    }

    interface FencedCut {
        String pipeline();
        String generation();
        long epoch();
        long errorGeneration();
        long sequence();
        String state();
        String errorCode();
        String phase() throws SQLException;
        SourcePosition checkpoint();
        boolean captureLeaseHeld() throws SQLException;
    }

    @FunctionalInterface
    interface Approval {
        void verify(FencedCut cut) throws Exception;
    }

    record Decision(String operation, String approvalHash, String actor, String reason, String receiptKey,
                    long afterSequence, long errorGeneration, Iterable<String> subscriptions,
                    SourcePosition checkpoint, Map<String, Object> evidence) {
        public Decision {
            evidence = Map.copyOf(evidence);
        }
    }

    <T> T observe(T empty, ReceiptRead<T> read) throws SQLException;

    /** Verifies the cut, rejects pending target gaps and persists the decision before releasing the fence. */
    Map<String, Object> approve(Decision decision, Approval approval, Callable<Void> authorize) throws Exception;
}
