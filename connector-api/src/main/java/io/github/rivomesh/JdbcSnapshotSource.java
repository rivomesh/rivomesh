package io.github.rivomesh;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Per-table JDBC snapshots with one physical source identity. Streaming adapters own their own positions. */
public abstract class JdbcSnapshotSource implements SourceAdapter {
    private final List<String> schemas;
    private final Map<String,List<String>> selected;

    protected JdbcSnapshotSource(List<String> schemas, Map<String,List<String>> selected) {
        this.schemas = schemas;
        this.selected = selected;
    }

    /** Returns a new transaction after checking the live product and identity against the initial baseline. */
    protected abstract Connection begin() throws SQLException;

    @FunctionalInterface
    protected interface TransactionSetup {
        void prepare(Connection connection) throws SQLException;
    }

    /** The caller owns the transaction only after setup and identity checks succeed. */
    protected static Connection beginChecked(Connection connection, TransactionSetup setup) throws SQLException {
        try {
            setup.prepare(connection);
            return connection;
        } catch (SQLException | RuntimeException failure) {
            try { connection.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }
    protected abstract SourcePosition baseline();
    protected abstract List<TableSchema> tables(Connection db, String schema, List<String> names) throws SQLException;
    protected abstract Snapshot rows(Connection db, TableSchema table) throws Exception;

    @Override public final List<TableSchema> discover() throws SQLException {
        var result = new ArrayList<TableSchema>();
        try (var db = begin()) {
            for (String schema : schemas)
                result.addAll(tables(db, schema, selected.getOrDefault(schema, List.of())));
        }
        return List.copyOf(result);
    }

    /** A caller reading the outbox head already owns this transaction. */
    final TableSchema describe(Connection db, TableSchema table) throws SQLException {
        return tables(db, table.database, List.of(table.name)).getFirst();
    }

    @Override public final Snapshot snapshot(TableSchema table) throws Exception {
        return JdbcSnapshotRows.openVerified(begin(), table, this::tables, db -> rows(db, table));
    }

    @Override public final SourcePosition position() throws SQLException {
        try (var ignored = begin()) { return baseline(); }
    }

    @Override public final boolean covers(SourcePosition captured, SourcePosition required) {
        return baseline().equals(captured) && baseline().equals(required);
    }

    @Override public final void validateFailover(SourcePosition captured, List<SourcePosition> dependencies)
            throws SQLException {
        var observed = position();
        if ((captured != null && !observed.equals(captured)) || dependencies.stream().anyMatch(p -> !observed.equals(p)))
            throw new IllegalStateException(type() + "_SOURCE_POSITION_CHANGED");
    }

    @Override public final void checkTopology(SourcePosition captured, List<SourcePosition> dependencies)
            throws SQLException {
        validateFailover(captured, dependencies);
    }

    @Override public final Stream stream(SourcePosition captured, Receiver receiver) {
        throw new UnsupportedOperationException(type() + "_SOURCE_SNAPSHOT_ONLY");
    }

    @Override public final boolean includes(SourcePosition position, String transactionId) { return false; }
    @Override public final void close() {} // Only the returned cursor can outlive a method call.
}
