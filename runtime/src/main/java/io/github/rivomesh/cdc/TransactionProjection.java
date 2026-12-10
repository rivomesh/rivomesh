package io.github.rivomesh.cdc;

import java.util.function.Function;
import java.util.function.Predicate;

/** The exact subscriber transaction hashed by both automatic apply and recovery. */
public final class TransactionProjection {
    private TransactionProjection() {}

    public static SourceTransaction project(SourceTransaction normalized, Function<Change,TableSchema> schemas,
                                            Predicate<TableSchema> includes) {
        SourceTransaction projected = TransactionCopy.header(normalized);
        for (Change change : normalized.changes) {
            if (change.operation == Change.Operation.BARRIER) {
                projected.changes.add(TransactionCopy.change(change));
                continue;
            }
            TableSchema table = schemas.apply(change);
            if (table == null) throw new IllegalStateException("HISTORICAL_SCHEMA_MISSING");
            if (includes.test(table)) projected.changes.add(TransactionCopy.change(change));
        }
        return projected;
    }
}
