package io.github.rivomesh;

public final class Gbase8cGrid extends PgCompatibleGrid {
    @Override PgCompatibleRestrictedQuery provider() { return new Gbase8cRestrictedQuery(); }

    public static final class Plan extends Planner {
        @Override String product() { return Gbase8cSourceProvider.PRODUCT; }
    }

    public static final class Write extends Writer {
        @Override PgCompatibleRestrictedQuery provider() { return new Gbase8cRestrictedQuery(); }
    }

    public static final class PlanEstimate extends PgGridOrigin.Estimate {
        @Override public Descriptor descriptor() {
            return new Descriptor(Gbase8cSourceProvider.PRODUCT,"query.estimate",1,View.TABLE,java.util.Set.of(Action.QUERY),200);
        }
    }
}
