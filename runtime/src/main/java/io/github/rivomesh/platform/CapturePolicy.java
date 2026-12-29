package io.github.rivomesh.platform;

import io.github.rivomesh.api.ReplicationProfile;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import static io.github.rivomesh.api.ReplicationProfile.ReplicationCapability.INCREMENTAL;

/** Advice for a new task only. Never infer a checkpoint or rewrite a saved configuration. */
final class CapturePolicy {
    private CapturePolicy() {}
    enum Stage { RESEARCHED, PROTOTYPE, READER_IMPLEMENTED, RUNTIME_INTEGRATED, PRODUCTION_READY }
    enum Selection { NATIVE_PREFERRED, EXPLICIT_ONLY, LEGACY_COMPATIBLE, DEPRECATED }

    static Selection selection(ReplicationProfile route) {
        if (!route.capabilities().contains(INCREMENTAL) || route.mechanism()==null)
            return Selection.EXPLICIT_ONLY;
        return switch(route.mechanism()) {
            case TRANSACTION_LOG, LOGICAL_REPLICATION, DATABASE_CDC, CHANGE_STREAM, WAL_REPLICATION ->
                switch(route.verification()) {
                    case VERIFIED, PARTIALLY_VERIFIED -> Selection.NATIVE_PREFERRED;
                    default -> Selection.EXPLICIT_ONLY;
                };
            case TRANSACTIONAL_OUTBOX, APPEND_FEED -> Selection.LEGACY_COMPATIBLE;
            default -> Selection.EXPLICIT_ONLY;
        };
    }

    static Optional<String> preferred(List<ReplicationProfile> profiles, Collection<String> installed) {
        if (installed.size()<2) return Optional.empty();
        var candidates = profiles.stream().filter(p -> installed.contains(p.routeId()))
                .filter(p -> selection(p)==Selection.NATIVE_PREFERRED).map(ReplicationProfile::routeId).toList();
        return candidates.size()==1 ? Optional.of(candidates.getFirst()) : Optional.empty();
    }
}
