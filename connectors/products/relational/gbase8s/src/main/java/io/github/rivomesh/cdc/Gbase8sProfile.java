package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JdbcOwnershipLayout;
import io.github.rivomesh.api.JdbcSqlTarget;
import io.github.rivomesh.api.TaskScope;
import io.github.rivomesh.SyncFailure;

import java.sql.*;
import java.util.*;

/** Single, logged UTF-8 database profile for the native GBase 8s SQLI protocol. */
public final class Gbase8sProfile implements JdbcSqlTarget {
    private static final String CURRENT_RECEIPT_PREFIX = "rm_sink_";
    private static final String LEGACY_RECEIPT_PREFIX = "rm3_sink_";
    private static final List<String> JOB_KEY = List.of("pipeline_id", "subscription_id");
    private static final List<String> TABLE_KEY = List.of("pipeline_id", "subscription_id", "table_id");

    enum ReceiptLayout {
        CURRENT(CURRENT_RECEIPT_PREFIX, JdbcOwnershipLayout.CURRENT_TABLE),
        LEGACY(LEGACY_RECEIPT_PREFIX, JdbcOwnershipLayout.LEGACY_TABLE);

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

    public static final Gbase8sProfile INSTANCE = new Gbase8sProfile();

    private Gbase8sProfile() {}

    @Override public boolean matches(Connection c) throws SQLException {
        return "GBase 8s Server".equalsIgnoreCase(c.getMetaData().getDatabaseProductName());
    }

    @Override public void validateNamespaces(String metadata, Collection<String> business) {
        if (business.size() != 1 || !business.contains(metadata))
            throw new IllegalArgumentException("GBASE8S_ONE_LOGGED_DATABASE_REQUIRED");
    }
    @Override public void validateMappings(TaskScope.Target scope, String metadata, Collection<String> business) {
        if (!"MYSQL".equals(scope.sourceProduct()) || !metadata.matches("[a-z][a-z0-9_]{0,62}"))
            throw new IllegalArgumentException("GBASE8S_ONE_LOGGED_DATABASE_REQUIRED");
        validateNamespaces(metadata, business);
    }
    @Override public boolean choosesReceiptLayout() { return true; }
    @Override public boolean supportsTableRouting() { return true; }
    @Override public boolean networkTimeoutUnsupported(SQLException failure) {
        return failure.getErrorCode() == -79700 && "IX000".equals(failure.getSQLState());
    }
    @Override public String structureConstraintsSql() {
        return """
                SELECT c.constrname AS constraint_name,
                    TRIM(CASE c.constrtype WHEN 'U' THEN 'UNIQUE' ELSE 'CHECK' END) AS constraint_type
                FROM sysconstraints c JOIN systables t ON t.tabid=c.tabid
                WHERE DBINFO('dbname')=? AND t.tabname=? AND t.tabid>=100 AND c.constrtype IN ('C','U')
                ORDER BY c.constrname
                """;
    }
    @Override public boolean supportsLockedBaseline() { return true; }
    @Override public boolean hasTableValidation() { return true; }
    @Override public boolean usesConnectedDatabase() { return true; }
    @Override public boolean qualifyIndexName() { return true; }
    @Override public boolean schemaExists(Connection c, String schema) { return true; }
    @Override public boolean tableExists(Connection c, String schema, String table) throws SQLException {
        return tableExists(c, table);
    }
    @Override public String receiptTableName(String name) { return ReceiptLayout.CURRENT.receiptName(name); }
    @Override public String ownershipTable() { return JdbcOwnershipLayout.CURRENT_TABLE; }
    @Override public String receiptTransactionIdType() { return "LVARCHAR(512)"; }
    @Override public String updateLock() { return " FOR UPDATE"; }
    @Override public boolean updateReceiptBeforeLock() { return true; }
    @Override public String firstRowQuery(String table) { return "SELECT FIRST 1 1 FROM " + table; }
    @Override public String createSql(String sql) {
        return sql.startsWith("CREATE TABLE IF NOT EXISTS ") ? sql + " LOCK MODE ROW" : sql;
    }
    @Override public Boolean nativeColumnMatches(Connection c, String schema, String table, TableSchema.Column column,
                                                 ResultSetMetaData metadata, int index, String typeName) throws SQLException {
        return column.type == TableSchema.Type.STRING
                ? metadata.getColumnType(index) == Types.VARCHAR && metadata.getPrecision(index) >= 4 * column.length
                : null;
    }
    @Override public boolean reservedTableName(String table) { return reservedReceiptName(table); }
    @Override public ReceiptNames selectReceiptNames(Connection c, ReceiptIdentity identity) throws SQLException {
        var layout = receiptLayout(c, identity);
        return new ReceiptNames(layout.prefix, layout.owner, layout == ReceiptLayout.CURRENT);
    }
    @Override public void requireReceiptNames(Connection c, ReceiptIdentity identity, ReceiptNames expected) throws SQLException {
        if (!selectReceiptNames(c, identity).equals(expected))
            throw new IllegalStateException("GBASE8S_TARGET_LAYOUT_CHANGED");
    }
    @Override public void requireCurrentReceiptNames(Connection c) throws SQLException { requireCurrentLayout(c); }
    @Override public boolean duplicateKey(SQLException error) { return unique(error); }
    @Override public TableCatalog tableCatalog(Connection c, String schema, String table) throws SQLException {
        return catalog(c, table);
    }
    @Override public void requireOwnershipTable(Connection c, String schema, String table) throws SQLException {
        checkControlTable(c, table, List.of("table_name"));
    }
    @Override public void requireControlTable(Connection c, String namespace, String name, List<String> expectedKey) throws SQLException {
        checkControlTable(c, name, expectedKey);
    }
    @Override public void validateValue(TableSchema.Column column, String value) {
        if (column.type == TableSchema.Type.STRING && value.isEmpty())
            throw new IllegalArgumentException("GBASE8S_EMPTY_STRING_REQUIRES_PLAN");
    }
    @Override public void lockBaselineTable(Connection c, String name, String qualifiedName) throws SQLException, SyncFailure {
        Gbase8sExistingBaseline.lockPlainTable(c, name, qualifiedName);
    }

    public static boolean reservedReceiptName(String name) {
        String folded = name.toLowerCase(Locale.ROOT);
        return folded.startsWith(CURRENT_RECEIPT_PREFIX) || folded.startsWith(LEGACY_RECEIPT_PREFIX);
    }

    static void requireCurrentLayout(Connection c) throws SQLException {
        if (catalogLayout(controlTableIds(c).keySet()) == ReceiptLayout.LEGACY)
            throw new IllegalStateException("GBASE8S_TARGET_MIGRATION_REQUIRED");
    }

    static ReceiptLayout receiptLayout(Connection c, ReceiptIdentity identity) throws SQLException {
        Set<String> names = controlTableIds(c).keySet();
        ReceiptLayout layout = catalogLayout(names);
        if (layout == ReceiptLayout.LEGACY) requireExistingLegacyReceipt(c, identity, names);
        return layout;
    }

    static void requireReceiptLayout(Connection c, ReceiptIdentity identity, ReceiptLayout expected) throws SQLException {
        if (receiptLayout(c, identity) != expected) throw new IllegalStateException("GBASE8S_TARGET_LAYOUT_CHANGED");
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

    private static void requireExistingLegacyReceipt(Connection c, ReceiptIdentity identity, Set<String> names) throws SQLException {
        String job = ReceiptLayout.LEGACY.receiptName("job");
        String table = ReceiptLayout.LEGACY.receiptName("table");
        checkControlTable(c, job, JOB_KEY);
        checkControlTable(c, table, TABLE_KEY);
        boolean needsOwnership;
        String generation;
        try (var query = c.prepareStatement("SELECT fingerprint,generation,stream_seq FROM " + job
                + " WHERE pipeline_id=? AND subscription_id=?")) {
            query.setQueryTimeout(5);
            query.setString(1, identity.pipelineId());
            query.setString(2, identity.subscriptionId());
            try (var rows = query.executeQuery()) {
                if (!rows.next() || !Objects.equals(identity.fingerprint(), rows.getString(1))
                        || identity.generation() != null && !identity.generation().equals(rows.getString(2)))
                    throw new IllegalStateException("GBASE8S_TARGET_MIGRATION_REQUIRED");
                generation = rows.getString(2);
                needsOwnership = rows.getLong(3) > 0;
            }
        }
        String owner = ReceiptLayout.LEGACY.ownershipTable();
        boolean ownerExists = names.contains(owner);
        if (ownerExists) checkControlTable(c, owner, List.of("table_name"));
        if ((needsOwnership || hasLegacyRow(c, table, identity, null))
                && (!ownerExists || !hasLegacyRow(c, owner, identity, generation)))
            throw new IllegalStateException("GBASE8S_TARGET_LAYOUT_INCOMPLETE");
    }

    private static boolean hasLegacyRow(Connection c, String relation, ReceiptIdentity identity, String generation) throws SQLException {
        String sql = "SELECT FIRST 1 1 FROM " + relation + " WHERE pipeline_id=? AND subscription_id=?";
        if (generation != null) sql += " AND generation=?";
        try (var query = c.prepareStatement(sql)) {
            query.setQueryTimeout(5);
            query.setString(1, identity.pipelineId());
            query.setString(2, identity.subscriptionId());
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

    @Override public String columnType(TableSchema.Column column) {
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

    @Override public void validateTable(TableSchema table, List<PlannedIndex> indexes) {
        if (!"InnoDB".equals(table.sourceEngine) || table.name.toLowerCase(Locale.ROOT).startsWith(LEGACY_RECEIPT_PREFIX))
            throw new IllegalArgumentException("GBASE8S_SOURCE_OR_TABLE_UNSUPPORTED");
        for (TableSchema.Column column : table.columns) columnType(column);
        List<String> identity = table.primaryKey.isEmpty() ? table.identityKey : table.primaryKey;
        requireNumericKey(table, identity, "GBASE8S_TEXT_IDENTITY_REQUIRES_PLAN");
        for (var index : indexes) {
            if ("REQUIRES_PLAN".equals(index.action()))
                throw new IllegalStateException("INDEX_CONVERSION_REQUIRES_PLAN");
            if (index.unique()) requireNumericKey(table, index.columns(), "GBASE8S_TEXT_UNIQUE_REQUIRES_PLAN");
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

    static void checkControlTable(Connection c, String name, List<String> expectedKey) throws SQLException {
        TableCatalog found = catalog(c, name);
        if (!found.primary().equals(expectedKey))
            throw new IllegalStateException("GBASE8S_CONTROL_TABLE_KEY_MISMATCH");
    }

    static TableCatalog catalog(Connection c, String name) throws SQLException {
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
        return new TableCatalog(primary, indexes);
    }

    public static boolean unique(SQLException error) {
        return error.getErrorCode() == -239 || error.getErrorCode() == -268;
    }
}
