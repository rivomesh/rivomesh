package io.github.rivomesh.platform;

import java.time.Instant;
import java.util.Objects;
import java.util.Set;
import io.github.rivomesh.api.WorkspaceMutation.Path;

/** Identity checks supplement the current tenant and connection grants on every transition. */
final class WorkspaceReviewPolicy {
    private WorkspaceReviewPolicy() {}

    /** Both adapters retain their lossless, immutable payload. Never log values or preview SQL. */
    record FrozenPlan<T>(T payload, Instant expiresAt, Set<Path> paths) {
        FrozenPlan {
            Objects.requireNonNull(payload);
            Objects.requireNonNull(expiresAt);
            paths = Set.copyOf(paths);
        }

        boolean accepts(FrozenPlan<T> current, Path action, Instant now) {
            return paths.contains(action) && current.paths.contains(action)
                    && expiresAt.equals(current.expiresAt) && now.isBefore(expiresAt)
                    && payload.equals(current.payload);
        }

        @Override public String toString() { return "FrozenPlan[redacted]"; }
    }

    static boolean independent(String proposer, String reviewer) {
        return proposer != null && !proposer.isBlank() && reviewer != null && !reviewer.isBlank()
                && !proposer.equals(reviewer);
    }

    static boolean mayExecute(String proposer, String reviewer, String executor) {
        return independent(proposer,reviewer) && Objects.equals(proposer,executor);
    }
}
