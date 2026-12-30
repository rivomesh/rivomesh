package io.github.rivomesh.api;

import java.sql.Connection;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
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

    record Column(int ordinal, String name, int jdbcType, boolean key, boolean writable,
                  @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
                  boolean insertOnly) {
        public Column(int ordinal, String name, int jdbcType, boolean key, boolean writable) {
            this(ordinal,name,jdbcType,key,writable,false);
        }
        /** Value representation shared by the grid preview, approval ledger and parameter binder.
         * Decimal and temporal values travel as strings to avoid rounding or timezone conversion. */
        public JdbcWorkspaceWriteProvider.Type bindingType() {
            return bindingType(jdbcType);
        }
        public static JdbcWorkspaceWriteProvider.Type bindingType(int jdbcType) {
            return switch (jdbcType) {
                case Types.TINYINT, Types.SMALLINT, Types.INTEGER -> JdbcWorkspaceWriteProvider.Type.INTEGER;
                case Types.BIGINT -> JdbcWorkspaceWriteProvider.Type.BIGINT;
                case Types.VARCHAR, Types.NVARCHAR, Types.LONGVARCHAR, Types.LONGNVARCHAR,
                     Types.ARRAY, Types.TIMESTAMP, Types.DATE, Types.TIME, Types.CHAR, Types.CLOB,
                     Types.NUMERIC, Types.BOOLEAN, Types.DOUBLE, Types.REAL, Types.OTHER, Types.TIMESTAMP_WITH_TIMEZONE -> JdbcWorkspaceWriteProvider.Type.TEXT;
                default -> throw new IllegalArgumentException("INVALID_CHANGE");
            };
        }

        public Column {
            if (insertOnly && (key || writable)) throw new IllegalArgumentException("INVALID_COLUMN");
        }
    }
    record Origin(String database, String schema, String table, List<Column> columns, String denial,
                  @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                  JdbcWorkspaceWriteProvider.Identity identity,
                  @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                  String unsupportedColumn) {
        public Origin(String database, String schema, String table, List<Column> columns, String denial,
                      JdbcWorkspaceWriteProvider.Identity identity) {
            this(database,schema,table,columns,denial,identity,null);
        }
        public Origin(String database, String schema, String table, List<Column> columns, String denial) {
            this(database, schema, table, columns, denial, null);
        }
        public Origin { columns = List.copyOf(columns); }
    }
    /** Return a non-executing estimate statement for a verified projection, or null to decline. */
    interface Estimate extends WorkspaceExtension {
        String estimate(String sql);
    }

    interface Lineage extends WorkspaceExtension {
        /** The bounded reader may cast or cap columns. Only its product can prove that projection. */
        default Origin inspectRestricted(Connection connection, RestrictedJdbcQueryProvider.Select projection,
                                         String sql) throws SQLException {
            return new Origin(null, null, null, List.of(), "UNVERIFIED_RESULT");
        }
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
