package io.github.rivomesh.cdc;

import java.sql.*;
import java.util.*;

/** Oracle PDB destination using pre-provisioned users and transaction-local receipts. */
public final class OracleSinkProfile {
    public static final String DRIVER = "oracle.jdbc.OracleDriver";

    private OracleSinkProfile() {}

    public static boolean product(Connection c) throws SQLException {
        return "Oracle".equalsIgnoreCase(c.getMetaData().getDatabaseProductName());
    }

    public static Map<String,String> check(Connection c) throws SQLException {
        var metadata = c.getMetaData();
        if (!product(c) || !Set.of(19,21,23).contains(metadata.getDatabaseMajorVersion()))
            throw new IllegalArgumentException("ORACLE_SINK_VERSION_UNSUPPORTED");
        List<String> identity = identity(c);
        String pdb = identity.get(1);
        if (pdb.isBlank() || pdb.equals("CDB$ROOT") || pdb.equals("PDB$SEED"))
            throw new IllegalArgumentException("ORACLE_SINK_PDB_REQUIRED");
        try (Statement query = c.createStatement();
             ResultSet row = query.executeQuery("SELECT VALUE FROM NLS_DATABASE_PARAMETERS WHERE PARAMETER='NLS_CHARACTERSET'")) {
            if (!row.next() || !"AL32UTF8".equals(row.getString(1)))
                throw new IllegalArgumentException("ORACLE_SINK_AL32UTF8_REQUIRED");
        }
        return Map.of("product","Oracle","pdb",pdb,"version",metadata.getDatabaseProductVersion());
    }

    public static List<String> identity(Connection c) throws SQLException {
        try (Statement query = c.createStatement(); ResultSet row = query.executeQuery(
                "SELECT SYS_CONTEXT('USERENV','DB_UNIQUE_NAME'),SYS_CONTEXT('USERENV','CON_NAME') FROM DUAL")) {
            if (!row.next() || row.getString(1)==null || row.getString(2)==null)
                throw new SQLException("ORACLE_SINK_IDENTITY_UNAVAILABLE");
            return List.of(row.getString(1),row.getString(2));
        }
    }

    public static void requireSchema(Connection c, String owner) throws SQLException {
        if (!lookup(c,"SELECT 1 FROM ALL_USERS WHERE USERNAME=?",owner))
            throw new IllegalArgumentException("ORACLE_SINK_SCHEMA_MUST_EXIST");
    }

    public static boolean tableExists(Connection c, String owner, String table) throws SQLException {
        return lookup(c,"SELECT 1 FROM ALL_TABLES WHERE OWNER=? AND TABLE_NAME=?",owner,table);
    }

    private static boolean lookup(Connection c, String sql, String... values) throws SQLException {
        try (PreparedStatement query = c.prepareStatement(sql)) {
            for (int i=0;i<values.length;i++) query.setString(i+1,values[i]);
            try (ResultSet rows = query.executeQuery()) { return rows.next(); }
        }
    }

    public static void checkDependencies(Connection c, String owner, String table) throws SQLException {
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

    static String type(TableSchema.Column col) {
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

    static void validate(TableSchema table, List<String> keys, List<IndexPolicy.Decision> indexes) {
        if (table.name.toLowerCase(Locale.ROOT).startsWith("rm3_sink_"))
            throw new IllegalArgumentException("RESERVED_TARGET_TABLE_NAME");
        for (TableSchema.Column column : table.columns) {
            type(column);
            if (keys.contains(column.name) && column.type==TableSchema.Type.STRING)
                throw new IllegalArgumentException("ORACLE_SINK_TEXT_IDENTITY_REQUIRES_PLAN");
        }
        for (IndexPolicy.Decision index : indexes) {
            for (String name : index.columns) {
                TableSchema.Column column = table.columns.get(table.column(name));
                if (textLob(column) || index.unique && column.type==TableSchema.Type.STRING)
                    throw new IllegalArgumentException("ORACLE_SINK_INDEX_REQUIRES_PLAN");
            }
        }
    }

    static boolean matches(TableSchema.Column col, ResultSetMetaData m, int index) throws SQLException {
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
