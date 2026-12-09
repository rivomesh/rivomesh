package io.github.rivomesh.api;

import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.recovery.FailureEvidence;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.function.Supplier;

/** Native constraint recovery and its durable receipt for an adopted destination table. */
public interface JdbcAdoptedUnique {
    record Target(String metadata, String pipeline, String subscription, String schema) {}

    record Approval(String requestId, String actor) {
        public Approval {
            try {
                FailureEvidence.uuid(requestId);
            } catch (IllegalArgumentException invalid) {
                throw new IllegalStateException("ADOPTED_UNIQUE_APPROVAL_INVALID");
            }
            if (actor == null || !actor.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}"))
                throw new IllegalStateException("ADOPTED_UNIQUE_APPROVAL_INVALID");
        }
    }

    record Proposal(String sourceIndex, String ordinaryIndex, String constraint, List<String> columns) {
        public Proposal { columns = List.copyOf(columns); }
    }

    record PlannedIndex(String action, Proposal proposal) {}

    record Adoption(String receiptSha256, String generation) {}

    record Receipt(Approval approval, String adoptionSha256, String generation, String tableId,
                   Proposal proposal, String ordinarySha256, String nativeSha256) {}

    record Outcome(Receipt receipt, boolean replayed) {}

    @FunctionalInterface
    interface Check { void verify(Receipt receipt) throws Exception; }

    Proposal candidate(TableSchema table, List<PlannedIndex> planned);

    boolean openRestoreReceipt(Connection connection, Target target) throws SQLException;

    Receipt verifyExisting(Connection connection, Target target, TableSchema table, Adoption adoption,
                           Supplier<Proposal> candidate) throws Exception;

    Outcome install(Connection connection, Target target, TableSchema table, Adoption adoption, Proposal proposal,
                    Receipt before, Approval approval, Check verify) throws Exception;
}
