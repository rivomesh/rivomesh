package io.github.rivomesh;

import java.util.Set;

public final class PostgresChangePlan extends PgGridPlan {
    @Override public Descriptor descriptor() {
        return new Descriptor("POSTGRESQL", "change.plan", 1, View.TABLE,
                Set.of(Action.INSERT,Action.UPDATE,Action.DELETE), 200);
    }
}
