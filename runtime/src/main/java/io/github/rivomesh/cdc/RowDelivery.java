package io.github.rivomesh.cdc;

/** Check the entire commit before the first DML statement or publication attempt. */
final class RowDelivery {
    private RowDelivery() {}

    static void validate(SourceTransaction transaction, boolean hasTruncateReview) {
        for (var change : transaction.changes) {
            switch (change.operation) {
                case INSERT, UPDATE, DELETE, BARRIER -> {}
                case TRUNCATE -> {
                    if (!hasTruncateReview) throw new IllegalStateException("TRUNCATE_PLAN_REQUIRED");
                }
                default -> throw new IllegalStateException("DDL_PLAN_REQUIRED");
            }
        }
    }
}
