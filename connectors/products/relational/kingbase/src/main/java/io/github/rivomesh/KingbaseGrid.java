package io.github.rivomesh;

public final class KingbaseGrid extends PgCompatibleGrid {
    @Override PgCompatibleRestrictedQuery provider() { return new KingbaseRestrictedQuery(); }

    public static final class Plan extends Planner {
        @Override String product() { return KingbaseSourceProvider.PRODUCT; }
    }

    public static final class Write extends Writer {
        @Override PgCompatibleRestrictedQuery provider() { return new KingbaseRestrictedQuery(); }
    }

    public static final class PlanEstimate extends PgGridOrigin.Estimate {
        @Override public Descriptor descriptor() {
            return new Descriptor(KingbaseSourceProvider.PRODUCT,"query.estimate",1,View.TABLE,java.util.Set.of(Action.QUERY),200);
        }
    }
}
