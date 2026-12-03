package io.github.rivomesh.cdc;

import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Map;
import java.util.regex.Pattern;

/** The native IBM Db2 LUW Type 4 profile shared by JDBC readers and writers. */
public final class Db2Profile {
    public static final String DRIVER = "com.ibm.db2.jcc.DB2Driver";
    public static final String UPDATE_LOCK = " WITH RS USE AND KEEP UPDATE LOCKS";
    private static final Pattern ADDRESS = Pattern.compile(
            "jdbc:db2://(\\[[0-9A-Fa-f:.]+\\]|[A-Za-z0-9.-]+)(?::([0-9]{1,5}))?/([A-Za-z0-9_@$#]+)"
                    + "(?::sslConnection=(true|false);)?");

    private Db2Profile() {}

    public static boolean validAddress(String endpoint) {
        if (endpoint == null) return false;
        var address = ADDRESS.matcher(endpoint);
        if (!address.matches()) return false;
        String port = address.group(2);
        try {
            return URI.create("tcp://" + address.group(1)).getHost() != null
                    && (port == null || Integer.parseInt(port) > 0 && Integer.parseInt(port) <= 65535);
        } catch (IllegalArgumentException invalid) {
            return false;
        }
    }

    public static boolean product(Connection connection) throws SQLException {
        String version = connection.getMetaData().getDatabaseProductVersion();
        return version != null && version.startsWith("SQL");
    }

    public static Map<String, String> check(Connection connection) throws SQLException {
        if (!product(connection)) throw new IllegalArgumentException("DB2_LUW_PROFILE_REQUIRED");
        return Map.of("database", currentDatabase(connection),
                "version", connection.getMetaData().getDatabaseProductVersion());
    }

    public static String currentDatabase(Connection connection) throws SQLException {
        try (var query = connection.prepareStatement("VALUES CURRENT SERVER")) {
            query.setQueryTimeout(5);
            try (var row = query.executeQuery()) {
                if (row.next()) return row.getString(1).stripTrailing();
            }
        }
        throw new SQLException("DB2_DATABASE_IDENTITY_UNAVAILABLE");
    }

    public static boolean missingTable(SQLException failure) {
        return failure.getErrorCode() == -204 && "42704".equals(failure.getSQLState());
    }

    public static boolean schemaExists(Connection db, String schema) throws SQLException {
        return exists(db, "SELECT 1 FROM SYSCAT.SCHEMATA WHERE SCHEMANAME=?", schema);
    }

    public static boolean tableExists(Connection db, String schema, String table) throws SQLException {
        return exists(db, "SELECT 1 FROM SYSCAT.TABLES WHERE TABSCHEMA=? AND TABNAME=? AND TYPE='T'", schema, table);
    }

    public static void requireNoTriggers(Connection db, String schema, String table) throws SQLException {
        if (exists(db, "SELECT 1 FROM SYSCAT.TRIGGERS WHERE TABSCHEMA=? AND TABNAME=?", schema, table))
            throw new IllegalStateException("TARGET_TRIGGERS_REQUIRE_PLAN");
    }

    private static boolean exists(Connection db, String sql, String... values) throws SQLException {
        try (var query = db.prepareStatement(sql)) {
            query.setQueryTimeout(5);
            query.setMaxRows(1);
            for (int i = 0; i < values.length; i++) query.setString(i + 1, values[i]);
            try (var row = query.executeQuery()) { return row.next(); }
        }
    }

    static String type(TableSchema.Column column) {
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

    static int jdbcType(TableSchema.Column column) {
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
