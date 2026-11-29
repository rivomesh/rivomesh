package io.github.rivomesh.platform;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;

/** Parses the small SQL subset exposed to query users and emits SQL from typed, allowlisted tokens. */
final class BoundedSelect {
    static final int MAX_ROWS = 32;
    static final int MAX_COLUMNS = 12;
    static final int MAX_CELL_CODE_POINTS = 128;
    private static final int MAX_SQL_LENGTH = 4096;
    private static final int MAX_PREDICATES = 8;
    private static final String IDENTIFIER = "[a-z_][a-z0-9_]{0,62}";
    private static final Pattern IDENTIFIER_PATTERN = Pattern.compile(IDENTIFIER);
    private static final String EQUALITY = IDENTIFIER + "\\s*=\\s*\\?";
    private static final Pattern SELECT = Pattern.compile(
            "\\s*SELECT\\s+(" + IDENTIFIER + "(?:\\s*,\\s*" + IDENTIFIER + "){0," + (MAX_COLUMNS - 1) + "})"
                    + "\\s+FROM\\s+(" + IDENTIFIER + ")\\.(" + IDENTIFIER + ")"
                    + "(?:\\s+WHERE\\s+(" + EQUALITY + "(?:\\s+AND\\s+" + EQUALITY + "){0," + (MAX_PREDICATES - 1) + "}))?\\s*",
            Pattern.CASE_INSENSITIVE);
    private static final Pattern AND = Pattern.compile("\\s+AND\\s+", Pattern.CASE_INSENSITIVE);

    enum Type {
        BOOLEAN(16, "bool"),
        INTEGER(23, "int4"),
        BIGINT(20, "int8"),
        TEXT(25, "text");

        private final int oid;
        private final String postgresName;

        Type(int oid, String postgresName) {
            this.oid = oid;
            this.postgresName = postgresName;
        }

        int oid() { return oid; }
        String postgresName() { return postgresName; }

        void validate(Object value) {
            boolean valid = switch (this) {
                case BOOLEAN -> value instanceof Boolean;
                case INTEGER -> value instanceof Integer;
                case BIGINT -> value instanceof Integer || value instanceof Long;
                case TEXT -> value instanceof String text && text.length() <= 2 * MAX_CELL_CODE_POINTS
                        && text.codePointCount(0, text.length()) <= MAX_CELL_CODE_POINTS
                        && text.codePoints().noneMatch(codePoint -> codePoint == 0
                                || (codePoint >= Character.MIN_SURROGATE && codePoint <= Character.MAX_SURROGATE));
            };
            if (!valid) throw new ConnectionQuery.Failure(ConnectionQuery.Code.INVALID);
        }

        void bind(PreparedStatement statement, int index, Object value) throws SQLException {
            switch (this) {
                case BOOLEAN -> statement.setBoolean(index, (Boolean) value);
                case INTEGER -> statement.setInt(index, (Integer) value);
                case BIGINT -> statement.setLong(index, ((Number) value).longValue());
                case TEXT -> statement.setString(index, (String) value);
            }
        }
    }

    record Table(String schema, String name) {
        Table {
            if (!identifier(schema) || !identifier(name) || schema.startsWith("pg_")
                    || schema.equals("information_schema")) {
                throw new ConnectionQuery.Failure(ConnectionQuery.Code.INVALID);
            }
        }

        String qualified() { return quote(schema) + "." + quote(name); }

        String mysqlQualified() { return mysqlQuote(schema) + "." + mysqlQuote(name); }

        String sqlServerQualified() { return sqlServerQuote(schema) + "." + sqlServerQuote(name); }
    }

    record Column(Type type, boolean redacted) {
        Column {
            if (type == null) throw new IllegalArgumentException("Query columns need a supported type");
        }
    }

    record Selection(String name, Column column) {}

    private record Filter(Selection selection, Object value) {
        String sql() {
            Type type = selection.column.type();
            String column = "q." + quote(selection.name);
            if (type == Type.TEXT) column += " COLLATE pg_catalog.\"C\"";
            return column + " OPERATOR(pg_catalog.=) ?::pg_catalog." + type.postgresName;
        }
    }

    private final Table table;
    private final List<Selection> selections;
    private final List<Filter> filters;
    private final int limit;

    private BoundedSelect(Table table, List<Selection> selections, List<Filter> filters, int limit) {
        this.table = table;
        this.selections = List.copyOf(selections);
        this.filters = List.copyOf(filters);
        this.limit = limit;
    }

    static BoundedSelect parse(String sql, List<?> parameters, int limit, Map<Table, Map<String, Column>> tables) {
        if (sql == null || sql.length() > MAX_SQL_LENGTH || parameters == null || parameters.size() > MAX_PREDICATES
                || limit < 1 || limit > MAX_ROWS) {
            throw new ConnectionQuery.Failure(ConnectionQuery.Code.INVALID);
        }
        var match = SELECT.matcher(sql);
        if (!match.matches()) throw new ConnectionQuery.Failure(ConnectionQuery.Code.INVALID);
        var table = new Table(normalize(match.group(2)), normalize(match.group(3)));
        var allowed = tables.get(table);
        if (allowed == null) throw new ConnectionQuery.Failure(ConnectionQuery.Code.FORBIDDEN);

        String[] projection = match.group(1).split("\\s*,\\s*");
        String[] predicates = match.group(4) == null ? new String[0] : AND.split(match.group(4));
        if (projection.length > MAX_COLUMNS || predicates.length != parameters.size()) {
            throw new ConnectionQuery.Failure(ConnectionQuery.Code.INVALID);
        }
        List<Selection> selections = new ArrayList<>();
        var names = new HashSet<String>();
        for (String token : projection) {
            Selection selection = selection(allowed, token);
            if (!names.add(selection.name())) throw new ConnectionQuery.Failure(ConnectionQuery.Code.INVALID);
            selections.add(selection);
        }
        List<Filter> filters = new ArrayList<>();
        for (int index = 0; index < predicates.length; index++) {
            String token = predicates[index];
            Selection selection = selection(allowed, token.substring(0, token.indexOf('=')).strip());
            if (selection.column().redacted()) throw new ConnectionQuery.Failure(ConnectionQuery.Code.FORBIDDEN);
            Object value = parameters.get(index);
            selection.column().type().validate(value);
            filters.add(new Filter(selection, value));
        }
        return new BoundedSelect(table, selections, filters, limit);
    }

    private static Selection selection(Map<String, Column> allowed, String token) {
        String name = normalize(token);
        Column column = allowed.get(name);
        if (column == null) throw new ConnectionQuery.Failure(ConnectionQuery.Code.FORBIDDEN);
        return new Selection(name, column);
    }

    Table table() { return table; }
    List<Selection> selections() { return selections; }
    int limit() { return limit; }

    Map<String, Integer> requiredColumns() {
        Map<String, Integer> columns = new HashMap<>();
        columnTypes().forEach((name, type) -> columns.put(name, type.oid()));
        return columns;
    }

    Map<String, Type> columnTypes() {
        Map<String, Type> columns = new HashMap<>();
        for (Selection selection : selections) columns.put(selection.name(), selection.column().type());
        for (Filter filter : filters) {
            Selection selection = filter.selection();
            columns.put(selection.name(), selection.column().type());
        }
        return columns;
    }

    String sql() {
        List<String> projections = selections.stream().map(selection -> {
            if (selection.column().redacted()) return "NULL::pg_catalog.text";
            String column = "q." + quote(selection.name());
            if (selection.column().type() == Type.TEXT) {
                return "pg_catalog.left(" + column + ", " + (MAX_CELL_CODE_POINTS + 1) + ")";
            }
            return column + "::pg_catalog.text";
        }).toList();
        List<String> predicates = filters.stream().map(Filter::sql).toList();
        String where = predicates.isEmpty() ? "" : " WHERE " + String.join(" AND ", predicates);
        return "SELECT " + String.join(", ", projections) + " FROM ONLY " + table.qualified() + " q"
                + where + " LIMIT ?";
    }

    String mysqlSql() {
        List<String> projections = selections.stream().map(selection -> {
            if (selection.column().redacted()) return "NULL";
            String column = "q." + mysqlQuote(selection.name());
            if (selection.column().type() == Type.BOOLEAN) {
                return "CASE CAST(" + column + " AS UNSIGNED) WHEN 1 THEN 'true' WHEN 0 THEN 'false' END";
            }
            if (selection.column().type() == Type.TEXT) {
                return "LEFT(" + column + ", " + (MAX_CELL_CODE_POINTS + 1) + ")";
            }
            return "CAST(" + column + " AS CHAR CHARACTER SET utf8mb4)";
        }).toList();
        List<String> predicates = filters.stream().map(filter -> {
            var selection = filter.selection();
            String column = "q." + mysqlQuote(selection.name());
            if (selection.column().type() == Type.TEXT) {
                return "CAST(" + column + " AS BINARY) = CAST(? AS BINARY)";
            }
            return column + " = ?";
        }).toList();
        String where = predicates.isEmpty() ? "" : " WHERE " + String.join(" AND ", predicates);
        return "SELECT " + String.join(", ", projections) + " FROM " + table.mysqlQualified() + " AS q"
                + where + " LIMIT ?";
    }

    String sqlServerSql() {
        List<String> projections = selections.stream().map(selection -> {
            if (selection.column().redacted()) return "CAST(NULL AS nvarchar(1))";
            String column = "q." + sqlServerQuote(selection.name());
            return switch (selection.column().type()) {
                case TEXT -> "LEFT(" + column + " COLLATE Latin1_General_100_CI_AS_SC, " + (MAX_CELL_CODE_POINTS + 1) + ")";
                case BOOLEAN -> "CASE " + column + " WHEN 1 THEN N'true' WHEN 0 THEN N'false' END";
                case INTEGER, BIGINT -> "CAST(" + column + " AS nvarchar(30))";
            };
        }).toList();
        List<String> predicates = filters.stream().map(filter -> {
            var selection = filter.selection();
            String column = "q." + sqlServerQuote(selection.name());
            if (selection.column().type() == Type.TEXT) {
                int bytes = ((String) filter.value()).length() * Character.BYTES;
                return "CONVERT(varbinary(max), " + column + ") = CONVERT(varbinary(max), CAST(? AS nvarchar(256)))"
                        + " AND DATALENGTH(" + column + ") = " + bytes;
            }
            return column + " = ?";
        }).toList();
        String where = predicates.isEmpty() ? "" : " WHERE " + String.join(" AND ", predicates);
        return "SELECT TOP (?) " + String.join(", ", projections) + " FROM " + table.sqlServerQualified() + " AS q"
                + where;
    }

    void bind(PreparedStatement statement) throws SQLException {
        int index = bindFilters(statement, 1);
        statement.setInt(index, limit + 1);
    }

    void bindSqlServer(PreparedStatement statement) throws SQLException {
        statement.setInt(1, limit + 1);
        bindFilters(statement, 2);
    }

    private int bindFilters(PreparedStatement statement, int index) throws SQLException {
        for (Filter filter : filters) filter.selection.column().type().bind(statement, index++, filter.value);
        return index;
    }

    static boolean identifier(String value) {
        return value != null && IDENTIFIER_PATTERN.matcher(value).matches();
    }

    private static String normalize(String value) { return value.toLowerCase(Locale.ROOT); }
    private static String quote(String identifier) { return "\"" + identifier + "\""; }
    private static String mysqlQuote(String identifier) { return "`" + identifier + "`"; }
    private static String sqlServerQuote(String identifier) { return "[" + identifier + "]"; }
}
