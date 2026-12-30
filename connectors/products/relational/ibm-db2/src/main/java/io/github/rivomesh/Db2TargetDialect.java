package io.github.rivomesh;

import io.github.rivomesh.api.JdbcOwnershipLayout;
import io.github.rivomesh.api.JdbcSqlTarget;
import io.github.rivomesh.api.TaskScope;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.ResultSetMetaData;
import java.sql.Types;
import java.util.Set;

/** Native Db2 LUW target SQL and its V1 receipt layout. */
final class Db2TargetDialect implements JdbcSqlTarget {
    static final Db2TargetDialect INSTANCE = new Db2TargetDialect();

    @Override public boolean matches(Connection connection) throws SQLException {
        String version = connection.getMetaData().getDatabaseProductVersion();
        return version != null && version.startsWith("SQL");
    }

    @Override public String receiptTableName(String logicalName) { return "rm_sink_" + logicalName; }
    @Override public String ownershipTable() { return JdbcOwnershipLayout.CURRENT_TABLE; }
    @Override public String createSql(String sql) {
        return sql.replaceFirst("^CREATE TABLE IF NOT EXISTS ", "CREATE TABLE ");
    }
    @Override public String updateLock() { return " WITH RS USE AND KEEP UPDATE LOCKS"; }
    @Override public String firstRowQuery(String qualifiedTable) {
        return "SELECT 1 FROM " + qualifiedTable + " FETCH FIRST 1 ROWS ONLY";
    }
    @Override public boolean qualifyIndexName() { return true; }

    @Override public boolean supportsPositionOnlyStart(TaskScope.Target scope, String captureRoute) {
        return Db2ContinuousSource.ROUTE.equals(captureRoute)
                && Db2ConnectionProfile.PRODUCT.equals(scope.sourceProduct())
                && scope.mode() == TaskScope.Mode.INCREMENTAL_ONLY
                && !scope.reuseBusinessStructure() && !scope.hasCustomRoutes() && !scope.managedJournal();
    }

    @Override public void validateTask(TaskScope.Target scope, boolean configuredDatabaseSource) {
        if ((!configuredDatabaseSource && !Set.of("MYSQL", Db2ConnectionProfile.PRODUCT).contains(scope.sourceProduct()))
                || (scope.mode() == TaskScope.Mode.INCREMENTAL_ONLY && !Db2ConnectionProfile.PRODUCT.equals(scope.sourceProduct()))
                || scope.reuseBusinessStructure())
            throw new IllegalArgumentException("DB2_TARGET_PROFILE_UNSUPPORTED");
    }

    @Override public Boolean nativeColumnMatches(Connection connection, String schema, String table, TableSchema.Column column,
                                                 ResultSetMetaData metadata, int index, String typeName) throws SQLException {
        int jdbcType = metadata.getColumnType(index);
        return switch (column.type) {
            case JSON -> typeName.equals("jsonb") || jdbcType == Types.CLOB;
            case TIME -> jdbcType == Types.VARCHAR;
            default -> null;
        };
    }

    @Override public boolean bindAsText(TableSchema.Type type) {
        return type == TableSchema.Type.JSON || type == TableSchema.Type.TIME;
    }

    @Override public boolean schemaExists(Connection db, String schema) throws SQLException {
        return exists(db, "SELECT 1 FROM SYSCAT.SCHEMATA WHERE SCHEMANAME=?", schema);
    }

    @Override public boolean tableExists(Connection db, String schema, String table) throws SQLException {
        return exists(db, "SELECT 1 FROM SYSCAT.TABLES WHERE TABSCHEMA=? AND TABNAME=? AND TYPE='T'", schema, table);
    }

    @Override public void checkOwnershipDependencies(Connection db, String schema, String table) throws SQLException {
        if (exists(db, "SELECT 1 FROM SYSCAT.TRIGGERS WHERE TABSCHEMA=? AND TABNAME=?", schema, table))
            throw new IllegalStateException("TARGET_TRIGGERS_REQUIRE_PLAN");
    }

    @Override public boolean checkBusinessTriggers(Connection db, String schema, String table, String writerTrigger)
            throws SQLException {
        checkOwnershipDependencies(db, schema, table);
        return true;
    }

    private static boolean exists(Connection db, String sql, String... values) throws SQLException {
        try (var query = db.prepareStatement(sql)) {
            query.setQueryTimeout(5);
            query.setMaxRows(1);
            for (int i = 0; i < values.length; i++) query.setString(i + 1, values[i]);
            try (var row = query.executeQuery()) { return row.next(); }
        }
    }

    @Override public String columnType(TableSchema.Column column) {
        return switch (column.type) {
            case BOOLEAN -> "BOOLEAN";
            case INT64 -> "BIGINT";
            case UINT64 -> "DECIMAL(20,0)";
            case DECIMAL -> {
                if (column.precision < 1 || column.precision > 31 || column.scale < 0 || column.scale > column.precision)
                    throw new IllegalArgumentException("DB2_DECIMAL_RANGE_UNSUPPORTED");
                yield "DECIMAL(" + column.precision + "," + column.scale + ")";
            }
            case FLOAT32 -> "REAL";
            case FLOAT64 -> "DOUBLE";
            case BYTES, GEOMETRY -> "BLOB(16M)";
            case STRING -> column.length > 0 && column.length <= 2000
                    ? "VARCHAR(" + column.length + " CODEUNITS32)" : "CLOB(16M)";
            case DATE -> "DATE";
            case DATETIME, TIMESTAMP -> "TIMESTAMP(6)";
            case TIME -> "VARCHAR(32)";
            case JSON -> "CLOB(16M)";
        };
    }

    @Override public int nullJdbcType(TableSchema.Column column) {
        return switch (column.type) {
            case BOOLEAN -> Types.BOOLEAN;
            case INT64 -> Types.BIGINT;
            case UINT64, DECIMAL -> Types.DECIMAL;
            case FLOAT32 -> Types.REAL;
            case FLOAT64 -> Types.DOUBLE;
            case BYTES, GEOMETRY -> Types.BLOB;
            case STRING -> column.length > 0 && column.length <= 2000 ? Types.VARCHAR : Types.CLOB;
            case DATE -> Types.DATE;
            case DATETIME, TIMESTAMP -> Types.TIMESTAMP;
            case TIME -> Types.VARCHAR;
            case JSON -> Types.CLOB;
        };
    }
}
