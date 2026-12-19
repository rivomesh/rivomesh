package io.github.rivomesh.api;

import java.sql.Connection;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.List;
import java.util.Set;

/** Optional ServiceLoader extension. Never pass client-supplied mappings or SQL to a planner. */
public interface WorkspaceExtension {
    enum Action { BROWSE, QUERY, INSERT, UPDATE, DELETE, PUBLISH, OPERATE }
    enum View { TABLE, JSON, TREE, STREAM }
    record Descriptor(String product, String capability, int version, View view, Set<Action> actions, int rowLimit) {
        public Descriptor {
            actions = Set.copyOf(actions);
            if (!product.matches("[A-Za-z0-9_-]{1,96}") || !capability.matches("[a-z][a-z0-9.-]{0,95}")
                    || actions.isEmpty() || rowLimit < 1 || view == null) throw new IllegalArgumentException("INVALID_DESCRIPTOR");
        }
    }
    Descriptor descriptor();
    /** Check local dependencies without opening a database connection. */
    default boolean installed() { return true; }

    /** A bounded, read-only projection. Handles are resolved by the owning provider. */
    interface Browser extends WorkspaceExtension {
        DataWorkspaceProvider.Preview browse(NativeSnapshotProvider.Login login, String handle, int limit)
                throws Exception;
    }

    record Column(int ordinal, String name, int jdbcType, boolean key, boolean writable) {}
    record Origin(String database, String schema, String table, List<Column> columns, String denial) {
        public Origin { columns = List.copyOf(columns); }
    }
    interface Lineage extends WorkspaceExtension {
        default Origin inspect(Connection connection, ResultSetMetaData metadata) throws SQLException {
            return new Origin(null, null, null, List.of(), "UNVERIFIED_RESULT");
        }
        default Origin inspect(Connection connection, ResultSetMetaData metadata, String sql) throws SQLException {
            return new Origin(null, null, null, List.of(), "UNVERIFIED_RESULT");
        }
    }

    /** Values are held server-side. SQL NULL is distinct from an omitted column. */
    record Value(int ordinal, String value) {}
    record Change(Action action, List<Value> before, List<Value> after) {
        public Change {
            if (action != Action.INSERT && action != Action.UPDATE && action != Action.DELETE)
                throw new IllegalArgumentException("INVALID_CHANGE");
            before = List.copyOf(before);
            after = List.copyOf(after);
        }
    }
    record Statement(String template, List<Value> parameters) {
        public Statement { parameters = List.copyOf(parameters); }
    }
    interface Planner extends WorkspaceExtension {
        /** The host owns transaction boundaries and verifies exactly one affected row per statement. */
        Statement compile(Origin origin, Change change);
    }
}
