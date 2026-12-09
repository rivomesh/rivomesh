package io.github.rivomesh.oracle;

import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.JdbcOwnershipLayout;
import io.github.rivomesh.api.JdbcSqlTarget;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.*;
import java.util.*;

/** Oracle PDB destination using pre-provisioned users and transaction-local receipts. */
final class OracleTargetDialect implements JdbcSqlTarget {
    static final OracleTargetDialect INSTANCE = new OracleTargetDialect();

    @Override public boolean precreatesBaselineOwnership() { return true; }
    @Override public void requireBaselineEngine(Connection connection) throws SQLException, SyncFailure {
        OracleExistingBaseline.requireServer(connection);
    }
    @Override public void lockBaselineTable(Connection connection, String table, String qualified) throws SQLException, SyncFailure {
        OracleExistingBaseline.lockTable(connection, qualified);
    }
    @Override public void verifyBaselineRelation(Connection connection, String schema, String table) throws SQLException, SyncFailure {
        OracleExistingBaseline.requirePlainTable(connection, schema, table);
    }
    @Override public void verifyBaselineControlTable(Connection connection, String schema, String table, String qualified)
            throws SQLException, SyncFailure {
        OracleExistingBaseline.requirePlainTable(connection, schema, table);
    }

    @Override public boolean matches(Connection connection) throws SQLException { return OracleConnection.product(connection); }
    @Override public io.github.rivomesh.api.JdbcWritePermissions writePermissions() {
        return OracleFlowGrants::destination;
    }

    @Override public String receiptTableName(String key) { return "rm_sink_" + key; }
    @Override public String ownershipTable() { return JdbcOwnershipLayout.CURRENT_TABLE; }
    @Override public String receiptIntegerType() { return "NUMBER(19,0)"; }
    @Override public String createSql(String sql) { return sql.replaceFirst("^CREATE TABLE IF NOT EXISTS ", "CREATE TABLE "); }
    @Override public String updateLock() { return " FOR UPDATE"; }
    @Override public String firstRowQuery(String qualifiedTable) { return "SELECT 1 FROM " + qualifiedTable + " FETCH FIRST 1 ROWS ONLY"; }
    @Override public boolean qualifyIndexName() { return true; }
    @Override public StructureQuery structureIndexes() {
        return new StructureQuery("""
                SELECT i.index_name, c.column_name, c.column_position, c.descend,
                       CASE WHEN i.uniqueness='UNIQUE' THEN 1 ELSE 0 END AS is_unique,
                       i.index_type, i.status
                  FROM all_indexes i JOIN all_ind_columns c ON c.index_owner=i.owner
                   AND c.index_name=i.index_name AND c.table_owner=i.table_owner AND c.table_name=i.table_name
                 WHERE i.table_owner=? AND i.table_name=?
                 ORDER BY i.owner, i.index_name, c.column_position
                """, List.of("name", "index_name", "column", "column_name", "position", "column_position",
                "direction", "descend", "unique", "is_unique", "nativeType", "index_type", "status", "status"));
    }

    @Override public StructureQuery structureForeignKeys() {
        return new StructureQuery("""
                SELECT f.constraint_name, fc.column_name, fc.position, f.r_owner,
                       p.table_name AS referenced_table, pc.column_name AS referenced_column
                  FROM all_constraints f
                  JOIN all_cons_columns fc ON fc.owner=f.owner AND fc.constraint_name=f.constraint_name
                  LEFT JOIN all_constraints p ON p.owner=f.r_owner AND p.constraint_name=f.r_constraint_name
                  LEFT JOIN all_cons_columns pc ON pc.owner=p.owner AND pc.constraint_name=p.constraint_name
                       AND pc.position=fc.position
                 WHERE f.owner=? AND f.table_name=? AND f.constraint_type='R'
                 ORDER BY f.constraint_name, fc.position
                """, List.of("name", "constraint_name", "column", "column_name", "position", "position",
                "referencedSchema", "r_owner", "referencedTable", "referenced_table", "referencedColumn", "referenced_column"));
    }

    @Override public String structureConstraintsSql() {
        return """
                SELECT constraint_name,CASE constraint_type WHEN 'U' THEN 'UNIQUE' ELSE 'CHECK' END AS constraint_type
                FROM all_constraints WHERE owner=? AND table_name=? AND constraint_type IN ('C','U') ORDER BY constraint_name
                """;
    }

    @Override public boolean supportsTableRouting() { return true; }
    @Override public boolean requiresPrecreatedNamespaces() { return true; }
    @Override public boolean duplicateKey(SQLException failure) { return failure.getErrorCode() == 1; }
    @Override public boolean retryCreate(SQLException failure, String query) { return failure.getErrorCode() == 955; }

    @Override public void requireControlTable(Connection c, String schema, String table, List<String> key) throws SQLException {
        checkOwnershipDependencies(c, schema, table);
    }

    @Override public boolean checkBusinessDependencies(Connection c, String schema, String table) throws SQLException {
        checkOwnershipDependencies(c, schema, table);
        return true;
    }

    @Override public void validateValue(TableSchema.Column column, String value) {
        if (column.type == TableSchema.Type.STRING && value.isEmpty())
            throw new IllegalArgumentException("ORACLE_SINK_EMPTY_STRING_REQUIRES_PLAN");
    }

    @Override public boolean bindNative(PreparedStatement statement, int index, TableSchema.Column column, String value)
            throws SQLException {
        if (column.type != TableSchema.Type.BOOLEAN) return false;
        if (!Set.of("true", "false", "1", "0").contains(value))
            throw new IllegalArgumentException("BOOLEAN_VALUE_INVALID");
        statement.setInt(index, value.equals("true") || value.equals("1") ? 1 : 0);
        return true;
    }

    @Override public boolean bindsCharacterStream(TableSchema.Column column) { return textLob(column); }

    @Override public boolean schemaExists(Connection c, String owner) throws SQLException {
        if (!lookup(c,"SELECT 1 FROM ALL_USERS WHERE USERNAME=?",owner))
            throw new IllegalArgumentException("ORACLE_SINK_SCHEMA_MUST_EXIST");
        return true;
    }

    @Override public boolean tableExists(Connection c, String owner, String table) throws SQLException {
        return lookup(c,"SELECT 1 FROM ALL_TABLES WHERE OWNER=? AND TABLE_NAME=?",owner,table);
    }

    private static boolean lookup(Connection c, String sql, String... values) throws SQLException {
        try (PreparedStatement query = c.prepareStatement(sql)) {
            for (int i=0;i<values.length;i++) query.setString(i+1,values[i]);
            try (ResultSet rows = query.executeQuery()) { return rows.next(); }
        }
    }

    @Override public void checkOwnershipDependencies(Connection c, String owner, String table) throws SQLException {
        if (lookup(c,"SELECT 1 FROM ALL_TRIGGERS WHERE TABLE_OWNER=? AND TABLE_NAME=?",owner,table))
            throw new IllegalStateException("TARGET_TRIGGERS_REQUIRE_PLAN");
        if (lookup(c,"SELECT 1 FROM ALL_CONSTRAINTS WHERE OWNER=? AND TABLE_NAME=? AND CONSTRAINT_TYPE='R'",owner,table)
                || lookup(c,"""
                   SELECT 1 FROM ALL_CONSTRAINTS r JOIN ALL_CONSTRAINTS k
                      ON k.OWNER=r.R_OWNER AND k.CONSTRAINT_NAME=r.R_CONSTRAINT_NAME
                    WHERE r.CONSTRAINT_TYPE='R' AND k.OWNER=? AND k.TABLE_NAME=?
                   """,owner,table))
            throw new IllegalStateException("TARGET_FOREIGN_KEYS_REQUIRE_PLAN");
    }

    @Override public String columnType(TableSchema.Column col) {
        return switch (col.type) {
            case BOOLEAN -> "NUMBER(1,0)";
            case INT64 -> "NUMBER(19,0)";
            case UINT64 -> "NUMBER(20,0)";
            case DECIMAL -> {
                if (col.precision<1 || col.precision>38 || col.scale<0 || col.scale>col.precision)
                    throw new IllegalArgumentException("ORACLE_SINK_DECIMAL_REQUIRES_PLAN");
                yield "NUMBER("+col.precision+","+col.scale+")";
            }
            case STRING -> textLob(col) ? "CLOB" : "VARCHAR2("+col.length+" CHAR)";
            case JSON -> "CLOB";
            default -> throw new IllegalArgumentException("ORACLE_SINK_TYPE_REQUIRES_PLAN");
        };
    }

    static boolean textLob(TableSchema.Column column) {
        return column.type==TableSchema.Type.JSON
                || column.type==TableSchema.Type.STRING && (column.length<1 || column.length>1000);
    }

    @Override public void validatePreparedTable(TableSchema table, String targetName, List<String> keys, List<PlannedIndex> indexes) {
        if (table.name.toLowerCase(Locale.ROOT).startsWith("rm3_sink_"))
            throw new IllegalArgumentException("RESERVED_TARGET_TABLE_NAME");
        for (TableSchema.Column column : table.columns) {
            columnType(column);
            if (keys.contains(column.name) && column.type==TableSchema.Type.STRING)
                throw new IllegalArgumentException("ORACLE_SINK_TEXT_IDENTITY_REQUIRES_PLAN");
        }
        for (PlannedIndex index : indexes) {
            for (String name : index.columns()) {
                TableSchema.Column column = table.columns.get(table.column(name));
                if (textLob(column) || index.unique() && column.type==TableSchema.Type.STRING)
                    throw new IllegalArgumentException("ORACLE_SINK_INDEX_REQUIRES_PLAN");
            }
        }
    }

    @Override public Boolean nativeColumnMatches(Connection c, String schema, String table, TableSchema.Column col,
                                                 ResultSetMetaData m, int index, String typeName) throws SQLException {
        int jdbc = m.getColumnType(index);
        if (textLob(col)) return jdbc==Types.CLOB;
        if (col.type==TableSchema.Type.STRING) return jdbc==Types.VARCHAR && m.getPrecision(index)>=col.length;
        int required = switch(col.type) {
            case BOOLEAN -> 1;
            case INT64 -> 19;
            case UINT64 -> 20;
            case DECIMAL -> col.precision;
            default -> Integer.MAX_VALUE;
        };
        return (jdbc==Types.NUMERIC || jdbc==Types.DECIMAL) && m.getPrecision(index)>=required
                && m.getScale(index)==(col.type==TableSchema.Type.DECIMAL?col.scale:0);
    }
}
