package io.github.rivomesh.api;

import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.TableSchema;
import java.sql.SQLException;
import java.util.List;

/** A read view that verifies its source stays pinned to the reviewed write fence. */
public interface FrozenSource extends AutoCloseable {
    @FunctionalInterface
    interface RowVisitor { void visit(List<Cell> cells) throws Exception; }

    interface Provider<S> {
        FrozenSource openFrozen(S settings, SourcePosition required, long maximumMillis) throws Exception;
    }

    SourcePosition boundary();
    String verify() throws SQLException;
    void verifyDurable() throws SQLException;
    TableSchema singleTable(String namespace) throws Exception;
    void scanRows(TableSchema table, int maximumRawRowBytes, int maximumRows, RowVisitor visitor) throws Exception;
}
