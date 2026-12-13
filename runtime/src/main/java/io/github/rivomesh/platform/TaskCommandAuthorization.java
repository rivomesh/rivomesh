package io.github.rivomesh.platform;

import java.util.Objects;

/** Versioned authorization for queued controls stored in the existing revision field. */
final class TaskCommandAuthorization {
    private static final String VERSION = "security-v1:";

    private TaskCommandAuthorization() {}

    static boolean supports(TaskRequest request) {
        return request.tuning() || request.routineControl();
    }

    static String issue(AccessControl.Principal actor) {
        return actor.browserSecurityRevision == null ? actor.authorizationRevision : VERSION + actor.browserSecurityRevision;
    }

    static boolean scoped(String proof) {
        return proof != null && proof.startsWith(VERSION);
    }

    static AccessControl.Principal resolve(AccountDirectory.State state, String id, String role,
                                           String proof, TaskRequest request) {
        AccessControl.Principal actor;
        if (scoped(proof)) {
            if (!supports(request)) return null;
            actor = AccountDirectory.browserPrincipal(state, id, proof.substring(VERSION.length()));
        } else {
            if (!Objects.equals(state.revision, proof)) return null;
            var user = state.users.get(id);
            actor = user == null || !user.enabled || user.deleted ? null : AccountDirectory.principal(state, user);
        }
        return actor != null && actor.role.name().equals(role) ? actor : null;
    }
}
