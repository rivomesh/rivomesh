package io.github.rivomesh.cdc;

import java.util.List;
import java.util.Map;

/** Binder for an approved native TRUNCATE. The approval document remains owned by the runtime. */
public record PostgresTruncateProof(PostgresTruncateEvidence event, String digest, List<RelationCut> relationCuts) {
    public static final String SOURCE_RESTART_IDENTITY = "postgresqlRestartIdentity";

    public PostgresTruncateProof {
        relationCuts = List.copyOf(relationCuts);
    }

    public record RelationCut(long relationOid, String tableId, String schemaSha256, String snapshotId,
                              Map<String, String> destinations) {
        public RelationCut {
            destinations = Map.copyOf(destinations);
        }
    }
}
