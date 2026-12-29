package io.github.rivomesh;

import java.util.Set;

public final class OpenGaussChangePlan extends PgGridPlan {
    @Override public Descriptor descriptor() {
        return new Descriptor("OPENGAUSS", "change.plan", 1, View.TABLE,
                Set.of(Action.INSERT,Action.UPDATE,Action.DELETE), 200);
    }
}
