package io.github.rivomesh.cdc;

import io.github.rivomesh.TargetOwnership;

import java.sql.*;
import java.util.*;

/** Single, logged UTF-8 database profile for the native GBase 8s SQLI protocol. */
public final class Gbase8sProfile {
    private static final String CURRENT_RECEIPT_PREFIX = "rm_sink_";
    private static final String LEGACY_RECEIPT_PREFIX = "rm3_sink_";
    private static final List<String> JOB_KEY = List.of("pipeline_id", "subscription_id");
    private static final List<String> TABLE_KEY = List.of("pipeline_id", "subscription_id", "table_id");

    enum ReceiptLayout {
        CURRENT(CURRENT_RECEIPT_PREFIX, TargetOwnership.CURRENT_TABLE),
        LEGACY(LEGACY_RECEIPT_PREFIX, TargetOwnership.TABLE);

        private final String prefix;
        private final String owner;

        ReceiptLayout(String prefix, String owner) {
            this.prefix = prefix;
            this.owner = owner;
        }

        String receiptName(String suffix) { return prefix + suffix; }
        String ownershipTable() { return owner; }
        Set<String> tables() { return Set.of(receiptName("job"), receiptName("table"), ownershipTable()); }
    }

    private Gbase8sProfile() {}

    public static boolean reservedReceiptName(String name) {
        String folded = name.toLowerCase(Locale.ROOT);
        return folded.startsWith(CURRENT_RECEIPT_PREFIX) || folded.startsWith(LEGACY_RECEIPT_PREFIX);
    }

    static void requireCurrentLayout(Connection c) throws SQLException {
        if (catalogLayout(controlTableIds(c).keySet()) == ReceiptLayout.LEGACY)
            throw new IllegalStateException("GBASE8S_TARGET_MIGRATION_REQUIRED");
    }

    static ReceiptLayout receiptLayout(Connection c, JdbcSink.Settings settings) throws SQLException {
        Set<String> names = controlTableIds(c).keySet();
        ReceiptLayout layout = catalogLayout(names);
        if (layout == ReceiptLayout.LEGACY) requireExistingLegacyReceipt(c, settings, names);
        return layout;
    }

    static void requireReceiptLayout(Connection c, JdbcSink.Settings settings, ReceiptLayout expected) throws SQLException {
        if (receiptLayout(c, settings) != expected) throw new IllegalStateException("GBASE8S_TARGET_LAYOUT_CHANGED");
    }

    private static ReceiptLayout catalogLayout(Set<String> names) {
        boolean legacy = !Collections.disjoint(names, ReceiptLayout.LEGACY.tables());
        if (legacy && !Collections.disjoint(names, ReceiptLayout.CURRENT.tables()))
            throw new IllegalStateException("GBASE8S_TARGET_LAYOUT_MIXED");
        ReceiptLayout layout = legacy ? ReceiptLayout.LEGACY : ReceiptLayout.CURRENT;
        if ((legacy || names.contains(layout.ownershipTable())) && !hasBothReceipts(names, layout))
            throw new IllegalStateException("GBASE8S_TARGET_LAYOUT_INCOMPLETE");
        return layout;
    }

    private static boolean hasBothReceipts(Set<String> names, ReceiptLayout layout) {
        return names.contains(layout.receiptName("job")) && names.contains(layout.receiptName("table"));
    }

    private static void requireExistingLegacyReceipt(Connection c, JdbcSink.Settings settings, Set<String> names) throws SQLException {
        String job = ReceiptLayout.LEGACY.receiptName("job");
        String table = ReceiptLayout.LEGACY.receiptName("table");
        requireControlTable(c, job, JOB_KEY);
        requireControlTable(c, table, TABLE_KEY);
        boolean needsOwnership;
        String generation;
        try (var query = c.prepareStatement("SELECT fingerprint,generation,stream_seq FROM " + job
                + " WHERE pipeline_id=? AND subscription_id=?")) {
            query.setQueryTimeout(5);
            query.setString(1, settings.pipelineId);
            query.setString(2, settings.id);
            try (var rows = query.executeQuery()) {
                if (!rows.next() || !Objects.equals(settings.fingerprint, rows.getString(1))
                        || settings.generation != null && !settings.generation.equals(rows.getString(2)))
                    throw new IllegalStateException("GBASE8S_TARGET_MIGRATION_REQUIRED");
                generation = rows.getString(2);
                needsOwnership = rows.getLong(3) > 0;
            }
        }
        String owner = ReceiptLayout.LEGACY.ownershipTable();
        boolean ownerExists = names.contains(owner);
        if (ownerExists) requireControlTable(c, owner, List.of("table_name"));
        if ((needsOwnership || hasLegacyRow(c, table, settings, null))
                && (!ownerExists || !hasLegacyRow(c, owner, settings, generation)))
            throw new IllegalStateException("GBASE8S_TARGET_LAYOUT_INCOMPLETE");
    }

    private static boolean hasLegacyRow(Connection c, String relation, JdbcSink.Settings settings, String generation) throws SQLException {
        String sql = "SELECT FIRST 1 1 FROM " + relation + " WHERE pipeline_id=? AND subscription_id=?";
        if (generation != null) sql += " AND generation=?";
        try (var query = c.prepareStatement(sql)) {
            query.setQueryTimeout(5);
            query.setString(1, settings.pipelineId);
            query.setString(2, settings.id);
            if (generation != null) query.setString(3, generation);
            try (var rows = query.executeQuery()) { return rows.next(); }
        }
    }

    static Map<String, Integer> controlTableIds(Connection c) throws SQLException {
        List<String> reserved = new ArrayList<>(ReceiptLayout.CURRENT.tables());
        reserved.addAll(ReceiptLayout.LEGACY.tables());
        String placeholders = String.join(",", Collections.nCopies(reserved.size(), "?"));
        var objects = new HashMap<String, Integer>();
        // This profile allows one database. A second owner or a view under a reserved name is ambiguous.
        String sql = "SELECT tabname,tabid,tabtype,locklevel FROM systables WHERE LOWER(tabname) IN (" + placeholders + ")";
        try (var query = c.prepareStatement(sql)) {
            query.setQueryTimeout(5);
            for (int i = 0; i < reserved.size(); i++) query.setString(i + 1, reserved.get(i));
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    String name = rows.getString(1);
                    int id = rows.getInt(2);
                    if (!reserved.contains(name) || id < 100 || !"T".equals(rows.getString(3))
                            || !"R".equals(rows.getString(4)) || objects.putIfAbsent(name, id) != null)
                        throw new IllegalStateException("GBASE8S_TARGET_LAYOUT_OBJECT_INVALID");
                }
            }
        }
        return Map.copyOf(objects);
    }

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
        if (!"InnoDB".equals(table.sourceEngine) || table.name.toLowerCase(Locale.ROOT).startsWith(LEGACY_RECEIPT_PREFIX))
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
