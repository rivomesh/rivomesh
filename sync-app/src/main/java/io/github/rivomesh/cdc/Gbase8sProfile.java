package io.github.rivomesh.cdc;

import java.sql.*;
import java.util.*;

/** Single, logged UTF-8 database profile for the native GBase 8s SQLI protocol. */
public final class Gbase8sProfile {
    private Gbase8sProfile() {}

    public static boolean product(Connection c) throws SQLException {
        return "GBase 8s Server".equalsIgnoreCase(c.getMetaData().getDatabaseProductName());
    }

    public static Map<String,String> check(Connection c, String database) throws SQLException {
        if (!product(c) || !c.getMetaData().getDatabaseProductVersion().startsWith("8.8"))
            throw new IllegalArgumentException("GBASE8S_88_REQUIRED");
        String sql = """
                SELECT d.name, d.is_logging, d.is_buff_log, d.is_ansi, l.dbs_collate
                FROM sysmaster.sysdatabases d JOIN sysmaster.sysdbslocale l ON l.dbs_dbsname=d.name
                WHERE d.name=DBINFO('dbname')
                """;
        try (Statement st = c.createStatement(); ResultSet rows = st.executeQuery(sql)) {
            if (!rows.next() || !database.equals(rows.getString(1).strip()))
                throw new IllegalArgumentException("GBASE8S_CONNECTED_DATABASE_MISMATCH");
            if (rows.getInt(2) != 1 || rows.getInt(3) != 0 || rows.getInt(4) != 0)
                throw new IllegalArgumentException("GBASE8S_UNBUFFERED_NON_ANSI_LOG_REQUIRED");
            if (!"zh_CN.57372".equalsIgnoreCase(rows.getString(5).strip()))
                throw new IllegalArgumentException("GBASE8S_UTF8_REQUIRED");
        }
        try (Statement st = c.createStatement()) {
            st.execute("SET LOCK MODE TO WAIT 5");
        }
        return Map.of("product", "GBase 8s Server", "version", c.getMetaData().getDatabaseProductVersion(),
                "database", database, "logging", "unbuffered", "encoding", "UTF-8");
    }

    static String type(TableSchema.Column column) {
        return switch (column.type) {
            case BOOLEAN -> "BOOLEAN";
            case INT64 -> "BIGINT";
            case UINT64 -> "DECIMAL(20,0)";
            case DECIMAL -> {
                if (column.precision < 1 || column.precision > 32 || column.scale < 0 || column.scale > column.precision)
                    throw new IllegalArgumentException("GBASE8S_DECIMAL_REQUIRES_PLAN");
                yield "DECIMAL(" + column.precision + "," + column.scale + ")";
            }
            case STRING -> {
                if (column.length < 1 || column.length > 63)
                    throw new IllegalArgumentException("GBASE8S_STRING_REQUIRES_PLAN");
                yield "VARCHAR(" + (4 * column.length) + ")";
            }
            default -> throw new IllegalArgumentException("GBASE8S_TYPE_REQUIRES_PLAN");
        };
    }

    public static void validate(TableSchema table, JdbcSink.UniquePolicy uniquePolicy) {
        if (!"InnoDB".equals(table.sourceEngine) || table.name.toLowerCase(Locale.ROOT).startsWith("rm3_sink_"))
            throw new IllegalArgumentException("GBASE8S_SOURCE_OR_TABLE_UNSUPPORTED");
        for (TableSchema.Column column : table.columns) type(column);
        List<String> identity = table.primaryKey.isEmpty() ? table.identityKey : table.primaryKey;
        requireNumericKey(table, identity, "GBASE8S_TEXT_IDENTITY_REQUIRES_PLAN");
        for (IndexPolicy.Decision index : IndexPolicy.plan(table, TargetProduct.GBASE_8S, uniquePolicy)) {
            if ("REQUIRES_PLAN".equals(index.action))
                throw new IllegalStateException("INDEX_CONVERSION_REQUIRES_PLAN");
            if (index.unique) requireNumericKey(table, index.columns, "GBASE8S_TEXT_UNIQUE_REQUIRES_PLAN");
        }
    }

    private static void requireNumericKey(TableSchema table, List<String> key, String code) {
        if (key.stream().anyMatch(name -> table.columns.get(table.column(name)).type == TableSchema.Type.STRING))
            throw new IllegalArgumentException(code);
    }

    /** The native driver returns an empty catalog on this server; use native table and index metadata. */
    public static boolean tableExists(Connection c, String name) throws SQLException {
        return tableId(c, name) != -1;
    }

    private static int tableId(Connection c, String name) throws SQLException {
        try (PreparedStatement query = c.prepareStatement("SELECT tabid,tabtype,locklevel FROM systables WHERE tabname=?")) {
            query.setString(1, name);
            try (ResultSet rows = query.executeQuery()) {
                if (!rows.next()) return -1;
                int tableId = rows.getInt(1);
                if (tableId < 100 || !"T".equals(rows.getString(2)) || !"R".equals(rows.getString(3)) || rows.next())
                    throw new IllegalStateException("GBASE8S_ROW_LOCK_TABLE_REQUIRED");
                return tableId;
            }
        }
    }

    public static void requireControlTable(Connection c, String name, List<String> expectedKey) throws SQLException {
        Catalog found = catalog(c, name);
        if (!found.primary().equals(expectedKey))
            throw new IllegalStateException("GBASE8S_CONTROL_TABLE_KEY_MISMATCH");
    }

    record Index(List<String> columns, boolean unique, boolean ascending) {}
    record Catalog(List<String> primary, Map<String,Index> indexes) {}

    static Catalog catalog(Connection c, String name) throws SQLException {
        int tableId = tableId(c, name);
        if (tableId == -1) throw new IllegalStateException("GBASE8S_TABLE_MISSING");
        String dependencySql = """
                SELECT constrid FROM sysconstraints WHERE tabid=? AND constrtype='R'
                UNION ALL SELECT constrid FROM sysreferences WHERE ptabid=?
                UNION ALL SELECT trigid FROM systriggers WHERE tabid=?
                """;
        try (PreparedStatement query = c.prepareStatement(dependencySql)) {
            query.setInt(1, tableId);
            query.setInt(2, tableId);
            query.setInt(3, tableId);
            try (ResultSet rows = query.executeQuery()) {
                if (rows.next()) throw new IllegalStateException("GBASE8S_TARGET_DEPENDENCIES_REQUIRE_PLAN");
            }
        }
        Map<Integer,String> columns = new HashMap<>();
        try (PreparedStatement query = c.prepareStatement("SELECT colno,colname FROM syscolumns WHERE tabid=?")) {
            query.setInt(1, tableId);
            try (ResultSet rows = query.executeQuery()) {
                while (rows.next()) columns.put(rows.getInt(1),rows.getString(2));
            }
        }
        Map<String,Index> indexes = new LinkedHashMap<>();
        List<String> primary = List.of();
        String indexSql = """
                SELECT i.idxname,i.idxtype,k.constrtype,i.part1,i.part2,i.part3,i.part4,i.part5,i.part6,i.part7,i.part8,
                       i.part9,i.part10,i.part11,i.part12,i.part13,i.part14,i.part15,i.part16
                FROM sysindexes i LEFT JOIN sysconstraints k ON k.tabid=i.tabid AND k.idxname=i.idxname
                WHERE i.tabid=?
                """;
        try (PreparedStatement query = c.prepareStatement(indexSql)) {
            query.setInt(1, tableId);
            try (ResultSet rows = query.executeQuery()) {
                while (rows.next()) {
                    List<String> key = new ArrayList<>();
                    boolean ascending = true;
                    for (int part = 4; part <= 19; part++) {
                        int number = rows.getInt(part);
                        if (number == 0) break;
                        String column = columns.get(Math.abs(number));
                        if (column == null) throw new IllegalStateException("GBASE8S_TARGET_INDEX_REQUIRES_PLAN");
                        key.add(column);
                        ascending &= number > 0;
                    }
                    if (key.isEmpty()) throw new IllegalStateException("GBASE8S_TARGET_INDEX_REQUIRES_PLAN");
                    indexes.put(rows.getString(1), new Index(key, "U".equals(rows.getString(2)), ascending));
                    if ("P".equals(rows.getString(3))) primary = key;
                }
            }
        }
        return new Catalog(primary, indexes);
    }

    public static boolean unique(SQLException error) {
        return error.getErrorCode() == -239 || error.getErrorCode() == -268;
    }
}
