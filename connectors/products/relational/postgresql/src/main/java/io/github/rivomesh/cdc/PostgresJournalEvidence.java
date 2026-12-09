package io.github.rivomesh.cdc;

import io.github.rivomesh.api.DatabaseSourceProvider.FailureEvidence;

import java.util.List;

/** pgoutput relation and truncate observations associated with a stopped capture. */
public final class PostgresJournalEvidence {
    private PostgresJournalEvidence() {}

    public static final List<FailureEvidence<?>> PROFILES = List.of(
            new FailureEvidence<>(PostgresRelationEvidence.FAILURE_CODE, "postgres_relation_failure",
                    "blockedRelationEvent", "POSTGRESQL_RELATION_EVIDENCE", PostgresRelationEvidence.class,
                    2 * 1024 * 1024, "protocol", "PGOUTPUT_V1_RELATION",
                    PostgresRelationEvidence::binds, PostgresRelationEvidence::failedRelation),
            new FailureEvidence<>(PostgresTruncateEvidence.FAILURE_CODE, "postgres_truncate_failure",
                    "blockedTruncateEvent", "POSTGRESQL_TRUNCATE_EVIDENCE", PostgresTruncateEvidence.class,
                    2 * 1024 * 1024, "protocol", "PGOUTPUT_V1_TRUNCATE",
                    PostgresTruncateEvidence::binds, PostgresTruncateEvidence::failedTruncate));
}
