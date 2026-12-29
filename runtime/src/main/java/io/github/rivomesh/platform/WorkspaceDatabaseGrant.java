package io.github.rivomesh.platform;

import io.github.rivomesh.api.JdbcWorkspaceWriteProvider;
import io.github.rivomesh.cdc.Codec;
import java.util.List;
import java.util.Set;

/** Additional database rights intersect the live connection ACL. No stored credentials. */
record WorkspaceDatabaseGrant(String revision, String parent, String database, Rights rights,
                              JdbcWorkspaceWriteProvider.Identity identity) {
    record Rights(Set<String> submit, Set<String> approve, Set<String> direct) {
        Rights {
            submit = Set.copyOf(submit);
            approve = Set.copyOf(approve);
            direct = Set.copyOf(direct);
            for (var ids : List.of(submit, approve, direct))
                if (ids.size() > 500 || ids.stream().anyMatch(id -> id.isBlank() || id.equals("*")))
                    throw new IllegalArgumentException("REQUEST_INVALID");
        }

        boolean allows(String actor, WorkspacePlanAdmission.Path path) {
            return (path == WorkspacePlanAdmission.Path.SUBMIT ? submit : direct).contains(actor);
        }
    }

    static String key(String connection, String tenant, String database) {
        return "database-" + Codec.sha256(Codec.encode(List.of(connection, tenant, database)));
    }
}
