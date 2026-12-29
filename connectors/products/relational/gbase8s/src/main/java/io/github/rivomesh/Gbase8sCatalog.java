package io.github.rivomesh;

import io.github.rivomesh.api.AnalyticalCatalog;
import io.github.rivomesh.api.AnalyticalCatalog.Column;
import io.github.rivomesh.api.AnalyticalCatalog.Item;
import io.github.rivomesh.api.AnalyticalCatalog.Projection;
import io.github.rivomesh.api.AnalyticalCatalog.TextLimit;
import io.github.rivomesh.api.JdbcWorkspaceProvider;
import io.github.rivomesh.api.NativeSnapshotProvider.CatalogSelection;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/** GBase 8s SQLI metadata scoped to the saved database and login's native read grants. */
public final class Gbase8sCatalog implements JdbcWorkspaceProvider {
    private static final String OBJECT = """
            t.tabid >= 1000 AND t.tabtype IN ('T','V')
            AND (t.secpolicyid IS NULL OR t.secpolicyid=0)
            AND LOWER(SUBSTR(t.tabname,1,8)) <> 'rm_sink_'
            AND LOWER(SUBSTR(t.tabname,1,9)) <> 'rm3_sink_'
            AND LOWER(t.tabname) NOT IN ('_rivomesh_owner','_rivomesh_owner_v3')
            """;
    private static final String ADMIN = "(t.owner=USER OR EXISTS "
            + "(SELECT 1 FROM sysusers u WHERE u.username=USER AND u.usertype='D'))";
    private static final String SELECT_TABLE = "(" + ADMIN + """
            OR EXISTS (SELECT 1 FROM systabauth a WHERE a.tabid=t.tabid
                AND a.grantee IN (USER,CURRENT_ROLE,'public') AND SUBSTR(a.tabauth,1,1) IN ('s','S')))
            """;
    private static final String SELECT_COLUMN = """
            EXISTS (SELECT 1 FROM syscolauth a WHERE a.tabid=t.tabid AND a.colno=c.colno
                AND a.grantee IN (USER,CURRENT_ROLE,'public') AND SUBSTR(a.colauth,1,1) IN ('s','S'))
            """;
    private static final String USER_COLUMN = "(c.colattr IS NULL OR MOD(c.colattr,2)=0)"
            + " AND (c.seclabelid IS NULL OR c.seclabelid=0)";
    private static final String VISIBLE = "(" + SELECT_TABLE
            + " OR EXISTS (SELECT 1 FROM syscolumns c WHERE c.tabid=t.tabid AND " + USER_COLUMN + " AND " + SELECT_COLUMN + "))";
    private static final String COLS = " FROM systables t JOIN syscolumns c ON c.tabid=t.tabid "
            + "LEFT JOIN sysxtdtypes x ON x.extended_id=c.extended_id WHERE t.tabid=?";
    private static final String COLUMN_FIELDS = " c.colname,c.coltype,c.collength,c.colno,c.extended_id,x.owner,x.name ";
    private static final int INDEX_COLUMNS = 16;
    private static final String PARTS = IntStream.rangeClosed(1, INDEX_COLUMNS).mapToObj(i -> "i.part" + i)
            .collect(Collectors.joining(","));

    @Override public String product() { return "GBASE_8S"; }
    @Override public String driver() { return "com.gbasedbt.jdbc.Driver"; }
    @Override public SelectLimit selectLimit() { return SelectLimit.FIRST; }
    @Override public String databaseListSql() { return null; }
    @Override public String currentDatabaseSql() { return "SELECT TRIM(DBINFO('dbname')) FROM systables WHERE tabid=1"; }
    @Override public String catalogCapability() { return "LOCAL_GBASE8S"; }
    @Override public CatalogBrowser catalogBrowser() { return Gbase8sCatalog::browse; }
    @Override public RelationReader relationReader() { return Gbase8sCatalog::read; }
    @Override public Map<String, String> catalogConnectionProperties() {
        return Map.of("LOGINTIMEOUT", "5000", "IFX_SOC_TIMEOUT", "5000");
    }
    @Override public String catalogFailure(SQLException failure) { return errorCode(failure); }

    private static String errorCode(SQLException failure) {
        String state = failure.getSQLState();
        if (failure instanceof SQLTimeoutException || List.of("HYT00", "HYT01", "57014").contains(state == null ? "" : state))
            return "CONNECTION_EXPLORER_TIMEOUT";
        if (failure.getErrorCode() == 1045 || failure.getErrorCode() == -951
                || state != null && state.startsWith("28"))
            return "CONNECTION_EXPLORER_AUTHENTICATION_REJECTED";
        if (forbidden(failure)) return "CONNECTION_EXPLORER_FORBIDDEN";
        if (state != null && state.startsWith("08")) return "CONNECTION_EXPLORER_NETWORK_UNAVAILABLE";
        return "CONNECTION_EXPLORER_QUERY_FAILED";
    }

    private static boolean forbidden(SQLException failure) {
        return "42501".equals(failure.getSQLState())
                || List.of(1044, 1142, 1143, -272, -551).contains(failure.getErrorCode());
    }

    @Override public boolean validateSqlConnection() { return true; }
    @Override public boolean nextResultWithoutCloseFlag() { return true; }


    @Override public String inspect(Connection connection) throws SQLException {
        String version = connection.getMetaData().getDatabaseProductVersion();
        if (!SqlIConnectionProfile.matches(connection) || !"8.8".equals(version))
            throw new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_PROFILE_MISMATCH");
        return version;
    }

    private enum Kind { CATALOG, SCHEMA, TABLE, COLUMN }

    static List<Item> browse(Connection connection, CatalogSelection page) throws SQLException {
        String database = page.catalog(), owner = page.schema(), table = page.table(), after = page.after();
        int limit = page.limit();
        Kind kind = database == null ? Kind.CATALOG : owner == null ? Kind.SCHEMA : table == null ? Kind.TABLE : Kind.COLUMN;
        if (database == null && owner != null || table != null && owner == null) throw AnalyticalCatalog.invalidSelection();
        if (table != null) AnalyticalCatalog.columnPosition(after);
        String current = database(connection);
        if (kind == Kind.CATALOG)
            return after == null || current.compareTo(after) > 0 ? List.of(new Item(current, null, null)) : List.of();
        requireDatabase(current, database);
        String cursor = after == null ? "" : after;
        return switch (kind) {
            case SCHEMA -> names(connection, limit, "SELECT FIRST " + limit + " t.owner FROM systables t WHERE " + OBJECT
                    + " AND " + VISIBLE + " AND t.owner>? GROUP BY t.owner ORDER BY t.owner", false, cursor);
            case TABLE -> names(connection, limit, "SELECT FIRST " + limit + " t.tabname,t.tabtype FROM systables t WHERE "
                    + OBJECT + " AND " + VISIBLE + " AND t.owner=? AND t.tabname>? ORDER BY t.tabname", true, owner, cursor);
            case COLUMN -> columnItems(connection, table(connection, owner, table), AnalyticalCatalog.columnPosition(after), limit);
            case CATALOG -> throw AnalyticalCatalog.invalidSelection();
        };
    }

    static RelationDetail read(Connection connection, String database, String owner, String table,
                               String kind, boolean postgresProjection) throws SQLException {
        requireDatabase(database(connection), database);
        Table selected = table(connection, owner, table);
        var text = new TextLimit();
        var unavailable = new ArrayList<>(List.of("identityAttributes", "generatedExpressions"));
        var columns = new ArrayList<Column>();
        Map<Integer, String> columnNames = new HashMap<>();
        var comments = columnComments(connection, selected, text);
        var defaults = defaults(connection, selected);
        try (var query = AnalyticalCatalog.detailQuery(connection, "SELECT" + COLUMN_FIELDS + COLS
                + visibleColumns() + " ORDER BY c.colno", selected.id()); var rows = query.executeQuery()) {
            while (rows.next()) {
                String name = name(rows, 1);
                int code = rows.getInt(2), position = rows.getInt(4);
                String type = nativeType(rows);
                var value = defaults.get(position);
                if (value != null && value.expression() == null && !unavailable.contains("defaultExpressions"))
                    unavailable.add("defaultExpressions");
                columnNames.put(position, name);
                AnalyticalCatalog.addDetail(columns, new Column(name, type, position, (code & 256) == 0,
                        comments.get(position), value == null ? null : text.read(value.expression()), null, null,
                        postgresProjection ? project(type, rows) : null));
            }
        }
        if (columns.isEmpty()) throw AnalyticalCatalog.tableNotVisible();

        String view = null, comment = null;
        var emptyKeys = Map.<String, Object>of("primaryKeys", List.of(), "foreignKeys", List.of(),
                "constraints", List.of(), "indexes", List.of());
        Map<String, Object> keys = emptyKeys;
        if (selected.full()) {
            comment = tableComment(connection, selected, text, unavailable);
            if (!selected.view()) {
                keys = keys(connection, selected.id(), columnNames, text, unavailable);
                unavailable.add("specialIndexes");
            }
        } else {
            unavailable.addAll(List.of("relationComment", "primaryKeys", "foreignKeys", "constraints", "indexes"));
        }
        if (selected.view()) {
            if (selected.admin()) view = segments(connection, text,
                    "SELECT viewtext FROM sysviews WHERE tabid=? ORDER BY seqno", selected.id());
            if (view == null) unavailable.add("viewDefinition");
        }
        return new RelationDetail(owner, owner, new AnalyticalCatalog.Relation(database, table, kind(selected.view()),
                comment, view, List.copyOf(columns), keys, List.copyOf(unavailable), text.truncated()));
    }

    private static String database(Connection connection) throws SQLException {
        try (var query = AnalyticalCatalog.boundedQuery(connection, 1, "SELECT FIRST 1 DBINFO('dbname') FROM systables");
             var row = query.executeQuery()) {
            String value = row.next() ? name(row, 1) : null;
            if (value != null && !value.isEmpty()) return value;
        }
        throw new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_SCOPE_UNAVAILABLE");
    }

    private static void requireDatabase(String current, String selected) {
        if (!current.equals(selected)) throw new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_SCOPE_NOT_VISIBLE");
    }

    private static Table table(Connection connection, String owner, String table) throws SQLException {
        try (var query = AnalyticalCatalog.boundedQuery(connection, 1, "SELECT t.tabid,t.owner,t.tabname,t.tabtype,CASE WHEN "
                + SELECT_TABLE + " THEN 1 ELSE 0 END,CASE WHEN " + ADMIN + " THEN 1 ELSE 0 END"
                + " FROM systables t WHERE " + OBJECT + " AND " + VISIBLE + " AND t.owner=? AND t.tabname=?",
                owner, table); var row = query.executeQuery()) {
            if (row.next() && owner.equals(name(row, 2)) && table.equals(name(row, 3)))
                return new Table(row.getInt(1), table, "V".equals(row.getString(4)), row.getInt(5) == 1, row.getInt(6) == 1);
        }
        throw AnalyticalCatalog.tableNotVisible();
    }

    private static List<Item> names(Connection connection, int limit, String sql, boolean tables,
                                                       Object... params) throws SQLException {
        var result = new ArrayList<Item>();
        try (var query = AnalyticalCatalog.boundedQuery(connection, limit, sql, params); var rows = query.executeQuery()) {
            while (rows.next()) result.add(new Item(name(rows, 1),
                    tables ? kind("V".equals(rows.getString(2))) : null, null));
        }
        return List.copyOf(result);
    }

    private static List<Item> columnItems(Connection connection, Table table, int after, int limit)
            throws SQLException {
        var result = new ArrayList<Item>();
        try (var query = AnalyticalCatalog.boundedQuery(connection, limit, "SELECT FIRST " + limit + COLUMN_FIELDS
                + COLS + visibleColumns() + " AND c.colno>? ORDER BY c.colno", table.id(), after);
             var rows = query.executeQuery()) {
            while (rows.next()) result.add(new Item(name(rows, 1), nativeType(rows),
                    rows.getInt(4)));
        }
        return List.copyOf(result);
    }

    private static String visibleColumns() {
        return " AND " + USER_COLUMN + " AND (" + SELECT_TABLE + " OR " + SELECT_COLUMN + ")";
    }

    private static String tableComment(Connection connection, Table table, TextLimit text,
                                       List<String> unavailable) throws SQLException {
        // syscomments keys by name and kind and does not identify an owner.
        try (var query = AnalyticalCatalog.boundedQuery(connection, 1, "SELECT COUNT(*) FROM systables WHERE tabname=? AND tabtype=?",
                table.name(), table.view() ? "V" : "T"); var rows = query.executeQuery()) {
            if (!rows.next() || rows.getInt(1) != 1) {
                unavailable.add("relationComment");
                return null;
            }
        }
        return segments(connection, text, "SELECT comments FROM syscomments WHERE tabname=? AND tabtype=?",
                table.name(), table.view() ? "V" : "T");
    }

    private static Map<Integer, String> columnComments(Connection connection, Table table, TextLimit text)
            throws SQLException {
        var values = new HashMap<Integer, String>();
        String sql = "SELECT c.colno,m.comments FROM systables t JOIN syscolumns c ON c.tabid=t.tabid"
                + " JOIN syscolcomms m ON m.tabid=c.tabid AND m.colno=c.colno WHERE t.tabid=?"
                + visibleColumns() + " ORDER BY c.colno,m.segno";
        try (var query = AnalyticalCatalog.detailQuery(connection, sql, table.id()); var rows = query.executeQuery()) {
            int count = 0;
            while (rows.next()) {
                ensureMetadataBound(++count);
                values.merge(rows.getInt(1), name(rows, 2), (left, right) -> text.read(left + right));
            }
        }
        return values;
    }

    private static Map<Integer, DefaultValue> defaults(Connection connection, Table table) throws SQLException {
        var values = new HashMap<Integer, DefaultValue>();
        String sql = "SELECT c.colno,d.type,d.\"default\",c.coltype,c.extended_id FROM systables t JOIN syscolumns c ON c.tabid=t.tabid"
                + " JOIN sysdefaults d ON d.tabid=c.tabid AND d.colno=c.colno WHERE t.tabid=? AND d.class='T'"
                + visibleColumns() + " ORDER BY c.colno";
        try (var query = AnalyticalCatalog.detailQuery(connection, sql, table.id()); var rows = query.executeQuery()) {
            int count = 0;
            while (rows.next()) {
                ensureMetadataBound(++count);
                String value = switch (rows.getString(2)) {
                    case "C" -> "CURRENT";
                    case "N" -> "NULL";
                    case "S" -> "DBSERVERNAME";
                    case "T" -> "TODAY";
                    case "U" -> "USER";
                    case "L" -> literal(rows.getString(3), rows.getInt(4) & 255, rows.getInt(5));
                    default -> null;
                };
                values.put(rows.getInt(1), new DefaultValue(value));
            }
        }
        return values;
    }

    private static String literal(String raw, int code, int extension) {
        if (raw == null) return null;
        int terminator = raw.indexOf('\0');
        raw = terminator >= 0 ? raw.substring(0, terminator) : raw.stripTrailing();
        if (extension == 1 || code == 0 || code == 13 || code == 15 || code == 16)
            return "'" + raw.replace("'", "''") + "'";
        if (extension == 5 || code == 45) {
            if ("t".equalsIgnoreCase(raw)) return "TRUE";
            if ("f".equalsIgnoreCase(raw)) return "FALSE";
            return null;
        }
        // Other native literal defaults carry a binary token before their textual form.
        int separator = raw.indexOf(' ');
        String value = separator == -1 ? "" : raw.substring(separator + 1).strip();
        return value.matches("[+-]?[0-9]+(?:\\.[0-9]+)?") ? value : null;
    }

    private static Map<String, Object> keys(Connection connection, int table, Map<Integer, String> columns,
                                            TextLimit text, List<String> unavailable) throws SQLException {
        var nativeIndexes = indexes(connection, table);
        var primary = new ArrayList<Map<String, Object>>();
        var foreign = new ArrayList<Map<String, Object>>();
        var constraints = new ArrayList<Map<String, Object>>();
        var indexes = new ArrayList<Map<String, Object>>();
        for (var index : nativeIndexes.values()) {
            int position = 0;
            for (int part : index.parts()) {
                String column = columns.get(Math.abs(part));
                if (column == null) continue;
                AnalyticalCatalog.addDetail(indexes, Map.of("name", index.name(), "column", column, "position", ++position,
                        "unique", index.unique(), "direction", part < 0 ? "DESC" : "ASC"));
            }
        }
        boolean hiddenReference = false;
        try (var query = AnalyticalCatalog.detailQuery(connection, """
                SELECT c.constrid,c.constrname,c.constrtype,c.idxname,r.ptabid,r.primary,r.updrule,r.delrule
                FROM sysconstraints c LEFT JOIN sysreferences r ON r.constrid=c.constrid
                WHERE c.tabid=? AND c.constrtype IN ('P','R','U','C') ORDER BY c.constrid
                """, table); var rows = query.executeQuery()) {
            int count = 0;
            while (rows.next()) {
                ensureMetadataBound(++count);
                String constraint = name(rows, 2), kind = rows.getString(3);
                Index index = nativeIndexes.get(name(rows, 4));
                if ("C".equals(kind)) {
                    var check = new LinkedHashMap<String, Object>();
                    check.put("name", constraint);
                    check.put("type", "CHECK");
                    String expression = segments(connection, text,
                            "SELECT checktext FROM syschecks WHERE constrid=? AND type='T' ORDER BY seqno", rows.getInt(1));
                    if (expression != null) check.put("definition", expression);
                    AnalyticalCatalog.addDetail(constraints, Map.copyOf(check));
                } else if (index != null) {
                    if ("P".equals(kind)) appendKey(primary, constraint, index, columns);
                    if ("U".equals(kind)) {
                        var names = index.parts().stream().map(part -> columns.get(Math.abs(part))).toList();
                        if (!names.contains(null)) AnalyticalCatalog.addDetail(constraints, Map.of("name", constraint, "type", "UNIQUE",
                                "columns", names));
                    }
                    if ("R".equals(kind)) {
                        var reference = reference(connection, rows.getInt(5), rows.getInt(6));
                        if (reference == null || reference.columns().size() != index.parts().size()) hiddenReference = true;
                        else {
                            for (int position = 0; position < index.parts().size(); position++) {
                                String column = columns.get(Math.abs(index.parts().get(position)));
                                if (column == null) continue;
                                AnalyticalCatalog.addDetail(foreign, Map.of("name", constraint, "column", column, "position", position + 1,
                                        "referencedSchema", reference.owner(), "referencedTable", reference.table(),
                                        "referencedColumn", reference.columns().get(position), "nativeUpdateRule", rows.getString(7),
                                        "nativeDeleteRule", rows.getString(8)));
                            }
                        }
                    }
                }
            }
        }
        if (hiddenReference) unavailable.add("foreignKeyReferences");
        return Map.of("primaryKeys", List.copyOf(primary), "foreignKeys", List.copyOf(foreign),
                "constraints", List.copyOf(constraints), "indexes", List.copyOf(indexes));
    }

    private static Map<String, Index> indexes(Connection connection, int table) throws SQLException {
        var result = new LinkedHashMap<String, Index>();
        try (var query = AnalyticalCatalog.detailQuery(connection, "SELECT i.idxname,i.idxtype," + PARTS
                + " FROM sysindexes i WHERE i.tabid=? AND i.idxtype IN ('U','D') ORDER BY i.idxname", table);
             var rows = query.executeQuery()) {
            while (rows.next()) {
                ensureMetadataBound(result.size() + 1);
                String name = name(rows, 1);
                result.put(name, new Index(name, "U".equals(rows.getString(2)), parts(rows, 3)));
            }
        }
        return result;
    }

    private static Reference reference(Connection connection, int table, int constraint) throws SQLException {
        String statement = "SELECT t.owner,t.tabname," + PARTS + " FROM systables t"
                + " JOIN sysconstraints c ON c.tabid=t.tabid JOIN sysindexes i ON i.tabid=t.tabid AND i.idxname=c.idxname"
                + " WHERE " + OBJECT + " AND " + SELECT_TABLE + " AND t.tabid=? AND c.constrid=?";
        String owner, relation;
        List<Integer> positions;
        try (var query = AnalyticalCatalog.boundedQuery(connection, 1, statement, table, constraint); var rows = query.executeQuery()) {
            if (!rows.next()) return null;
            owner = name(rows, 1);
            relation = name(rows, 2);
            positions = parts(rows, 3);
        }
        if (positions.isEmpty()) return null;
        String parameters = String.join(",", java.util.Collections.nCopies(positions.size(), "?"));
        var arguments = new ArrayList<>();
        arguments.add(table);
        positions.forEach(position -> arguments.add(Math.abs(position)));
        var columns = new HashMap<Integer, String>();
        try (var query = AnalyticalCatalog.boundedQuery(connection, INDEX_COLUMNS,
                "SELECT c.colno,c.colname FROM syscolumns c WHERE c.tabid=? AND " + USER_COLUMN
                        + " AND c.colno IN (" + parameters + ")", arguments.toArray());
             var rows = query.executeQuery()) {
            while (rows.next()) columns.put(rows.getInt(1), name(rows, 2));
        }
        var names = positions.stream().map(position -> columns.get(Math.abs(position))).toList();
        return names.contains(null) ? null : new Reference(owner, relation, names);
    }

    static List<String> primaryColumns(Connection db, String owner, String table) throws SQLException {
        String sql = "SELECT t.tabid," + PARTS + " FROM systables t"
                + " JOIN sysconstraints c ON c.tabid=t.tabid JOIN sysindexes i ON i.tabid=t.tabid AND i.idxname=c.idxname"
                + " WHERE t.owner=? AND t.tabname=? AND c.constrtype='P'";
        try (var query = AnalyticalCatalog.boundedQuery(db, 2, sql, owner, table); var rows = query.executeQuery()) {
            if (!rows.next()) return List.of();
            int id = rows.getInt(1);
            var positions = parts(rows, 2);
            if (rows.next()) throw new SQLException("OUTBOX_SCHEMA_INVALID");
            var names = new java.util.ArrayList<String>();
            for (int part : positions) {
                try (var q = AnalyticalCatalog.boundedQuery(db, 2,
                        "SELECT colname FROM syscolumns WHERE tabid=? AND colno=?", id, Math.abs(part));
                     var column = q.executeQuery()) {
                    if (!column.next()) throw new SQLException("OUTBOX_SCHEMA_INVALID");
                    names.add(name(column, 1));
                }
            }
            return List.copyOf(names);
        }
    }

    private static List<Integer> parts(ResultSet row, int start) throws SQLException {
        var parts = new ArrayList<Integer>(INDEX_COLUMNS);
        for (int i = 0; i < INDEX_COLUMNS; i++) {
            int part = row.getInt(start + i);
            if (part == 0) break;
            parts.add(part);
        }
        return List.copyOf(parts);
    }

    private static void appendKey(List<Map<String, Object>> rows, String constraint, Index index, Map<Integer, String> columns) {
        int position = 0;
        for (int part : index.parts()) {
            String column = columns.get(Math.abs(part));
            if (column != null)
                AnalyticalCatalog.addDetail(rows, Map.of("name", constraint, "column", column, "position", ++position));
        }
    }

    private static String segments(Connection connection, TextLimit text, String sql, Object... params)
            throws SQLException {
        String value = null;
        try (var query = AnalyticalCatalog.detailQuery(connection, sql, params); var rows = query.executeQuery()) {
            int count = 0;
            while (rows.next()) {
                ensureMetadataBound(++count);
                String segment = rows.getString(1);
                if (segment != null) value = text.read(value == null ? segment : value + segment);
            }
        }
        return value == null ? null : value.stripTrailing();
    }

    private static void ensureMetadataBound(int count) {
        if (count > AnalyticalCatalog.ROW_LIMIT)
            throw new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_RESPONSE_TOO_LARGE");
    }

    private static String name(ResultSet rows, int column) throws SQLException {
        String value = rows.getString(column);
        return value == null ? null : value.stripTrailing();
    }

    private static String nativeType(ResultSet row) throws SQLException {
        int code = row.getInt(2), length = row.getInt(3) & 65535, extension = row.getInt(5);
        if (extension != 0) {
            return switch (extension) {
                case 1 -> "LVARCHAR(" + length + ")";
                case 5 -> "BOOLEAN";
                case 10 -> "BLOB";
                case 11 -> "CLOB";
                default -> {
                    String owner = name(row, 6), name = name(row, 7);
                    yield name == null || name.isEmpty() ? "EXTENDED_TYPE(" + extension + ")"
                            : owner == null || owner.isEmpty() ? name : owner + "." + name;
                }
            };
        }
        return switch (code & 255) {
            case 0 -> "CHAR(" + length + ")";
            case 1 -> "SMALLINT";
            case 2 -> "INTEGER";
            case 3 -> "FLOAT";
            case 4 -> "SMALLFLOAT";
            case 5 -> numeric("DECIMAL", length);
            case 6 -> "SERIAL";
            case 7 -> "DATE";
            case 8 -> numeric("MONEY", length);
            case 10 -> qualified("DATETIME", length);
            case 11 -> "BYTE";
            case 12 -> "TEXT";
            case 13 -> variable("VARCHAR", length);
            case 14 -> qualified("INTERVAL", length);
            case 15 -> "NCHAR(" + length + ")";
            case 16 -> variable("NVARCHAR", length);
            case 17 -> "INT8";
            case 18 -> "SERIAL8";
            case 45 -> "BOOLEAN";
            case 52 -> "BIGINT";
            case 53 -> "BIGSERIAL";
            default -> "TYPE_CODE(" + (code & 255) + ")";
        };
    }

    private static String variable(String type, int length) {
        int maximum = length & 255, reserve = length >> 8;
        return type + "(" + maximum + (reserve == 0 ? "" : "," + reserve) + ")";
    }

    private static String numeric(String type, int length) {
        int precision = length >> 8, scale = length & 255;
        return type + (scale == 255 ? "(" + precision + ")" : "(" + precision + "," + scale + ")");
    }

    private static String qualified(String type, int length) {
        String start = unit(length >> 4 & 15), end = unit(length & 15);
        return start == null || end == null ? type : type + " " + start + " TO " + end;
    }

    private static String unit(int code) {
        return switch (code) {
            case 0 -> "YEAR";
            case 2 -> "MONTH";
            case 4 -> "DAY";
            case 6 -> "HOUR";
            case 8 -> "MINUTE";
            case 10 -> "SECOND";
            case 11, 12, 13, 14, 15 -> "FRACTION(" + (code - 10) + ")";
            default -> null;
        };
    }

    private static Projection project(String type, ResultSet row) throws SQLException {
        int extension = row.getInt(5);
        if (extension != 0) {
            return switch (extension) {
                case 1, 11 -> review("text", "CHECK_COLLATION");
                case 5 -> mapped("boolean");
                case 10 -> mapped("bytea");
                default -> new Projection(null, "UNMAPPED", "NO_SAFE_NATIVE_MAPPING");
            };
        }
        int code = row.getInt(2) & 255;
        return switch (code) {
            case 1 -> mapped("smallint");
            case 2 -> mapped("integer");
            case 3 -> mapped("double precision");
            case 4 -> mapped("real");
            case 5 -> (row.getInt(3) & 255) == 255 ? review("numeric", "CHECK_NATIVE_PRECISION")
                    : mapped(type.toLowerCase(Locale.ROOT).replaceFirst("decimal", "numeric"));
            case 6 -> review("integer", "CHECK_IDENTITY_SEQUENCE");
            case 7 -> mapped("date");
            case 8 -> review("numeric", "CHECK_CURRENCY_PRECISION");
            case 10 -> review("timestamp", "CHECK_DATETIME_QUALIFIER");
            case 11 -> mapped("bytea");
            case 0, 12, 13, 15, 16 -> review("text", "CHECK_COLLATION");
            case 14 -> review("interval", "CHECK_INTERVAL_QUALIFIER");
            case 17, 52 -> mapped("bigint");
            case 18, 53 -> review("bigint", "CHECK_IDENTITY_SEQUENCE");
            case 45 -> mapped("boolean");
            default -> new Projection(null, "UNMAPPED", "NO_SAFE_NATIVE_MAPPING");
        };
    }

    private static Projection mapped(String type) {
        return new Projection(type, "MAPPED", null);
    }

    private static Projection review(String type, String reason) {
        return new Projection(type, "REVIEW_REQUIRED", reason);
    }

    private static String kind(boolean view) { return view ? "VIEW" : "TABLE"; }
    private record Table(int id, String name, boolean view, boolean full, boolean admin) {}
    private record Index(String name, boolean unique, List<Integer> parts) {}
    private record Reference(String owner, String table, List<String> columns) {}
    private record DefaultValue(String expression) {}
}
