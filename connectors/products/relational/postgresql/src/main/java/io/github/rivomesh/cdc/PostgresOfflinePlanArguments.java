package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JdbcTargetMaintenance.OfflinePlanArguments;

import java.nio.file.Path;

enum PostgresOfflinePlanArguments implements OfflinePlanArguments {
    INSTANCE;

    @Override public Review review(String[] args) {
        boolean rekey = "review-postgres-hash-key".equals(args[0]);
        int operation = rekey ? 5 : 3;
        int export = operation + 2;
        int previous = export + 2;
        boolean sequential = args.length == previous + 2 && "--previous-operation".equals(args[previous]);
        if ((args.length != previous && !sequential) || rekey && !"--maintenance-url".equals(args[3])
                || !"--operation".equals(args[operation]) || !"--export-plan".equals(args[export]))
            throw new IllegalArgumentException(rekey ? "POSTGRES_REKEY_REVIEW_ARGS_INVALID" : "POSTGRES_STAGED_RESHAPE_REVIEW_ARGS_INVALID");
        return new Review(Path.of(args[2]), rekey ? args[4] : null, args[operation + 1],
                sequential ? args[previous + 1] : null, Path.of(args[export + 1]));
    }

    @Override public Apply apply(String[] args) {
        boolean rekey = "apply-postgres-hash-key".equals(args[0]);
        int plan = rekey ? 5 : 3;
        int digest = plan + 2;
        int confirmation = digest + 2;
        int optional = confirmation + 1;
        boolean abort = args.length == optional + 1 && "--abort".equals(args[optional]);
        if ((args.length != optional && !abort) || rekey && !"--maintenance-url".equals(args[3])
                || !"--plan".equals(args[plan]) || !"--expect-plan-sha256".equals(args[digest])
                || !"--confirm-offline-exclusive-database".equals(args[confirmation]))
            throw new IllegalArgumentException(rekey ? "POSTGRES_REKEY_APPLY_ARGS_INVALID" : "POSTGRES_STAGED_RESHAPE_APPLY_ARGS_INVALID");
        return new Apply(Path.of(args[2]), rekey ? args[4] : null, Path.of(args[plan + 1]), args[digest + 1], abort);
    }
}
