package io.github.rivomesh;

import java.util.Set;

public final class GaussDbGridPlan extends PgGridPlan {
    @Override public Descriptor descriptor() {
        return new Descriptor("GAUSSDB", "change.plan", 1, View.TABLE,
                Set.of(Action.INSERT,Action.UPDATE,Action.DELETE), 200);
    }
}
