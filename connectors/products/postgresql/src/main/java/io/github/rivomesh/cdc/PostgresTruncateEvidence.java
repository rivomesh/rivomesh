package io.github.rivomesh.cdc;

import io.github.rivomesh.api.SourcePosition;

import java.util.HashSet;
import java.util.List;

/** One complete pgoutput Truncate message observed inside the stopped transaction. */
public record PostgresTruncateEvidence(String checkpointSha256, String transactionFinalLsn,
                                       boolean cascade, boolean restartIdentity, List<Relation> relations) {
    public static final String FAILURE_CODE = "POSTGRESQL_TRUNCATE_REQUIRES_PLAN";
    public static final int MAX_RELATIONS = 256;
    private static final String INVALID = "POSTGRESQL_TRUNCATE_EVIDENCE_INVALID";

    public record Relation(long relationOid, String recordedNamespace, String recordedRelation) {
        public Relation {
            if (relationOid < 1 || relationOid > 0xffffffffL
                    || (recordedNamespace == null) != (recordedRelation == null)
                    || (recordedNamespace != null && (!PostgresRelationEvidence.identifier(recordedNamespace)
                            || !PostgresRelationEvidence.identifier(recordedRelation)))) {
                throw new IllegalArgumentException(INVALID);
            }
        }
    }

    public PostgresTruncateEvidence {
        if (!PostgresRelationEvidence.hash(checkpointSha256)
                || !PostgresRelationEvidence.validLsn(transactionFinalLsn)
                || relations == null || relations.isEmpty() || relations.size() > MAX_RELATIONS) {
            throw new IllegalArgumentException(INVALID);
        }
        relations = List.copyOf(relations);
        var unique = new HashSet<Long>();
        for (Relation relation : relations) {
            if (!unique.add(relation.relationOid())) throw new IllegalArgumentException(INVALID);
        }
    }

    static boolean binds(PostgresTruncateEvidence evidence, SourcePosition checkpoint) {
        return evidence != null && PostgresRelationEvidence.bindsCheckpoint(
                evidence.checkpointSha256, evidence.transactionFinalLsn, checkpoint);
    }

    public static PostgresTruncateEvidence failedTruncate(Throwable error) {
        for (Throwable cause = error; cause != null; cause = cause.getCause()) {
            if (cause instanceof Blocked observed) return observed.evidence;
        }
        return null;
    }

    public static final class Blocked extends PipelineFailure {
        private final PostgresTruncateEvidence evidence;

        public Blocked(PostgresTruncateEvidence evidence) {
            super(Phase.DDL, new IllegalStateException(FAILURE_CODE));
            this.evidence = evidence;
        }
    }
}
