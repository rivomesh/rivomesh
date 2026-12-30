package io.github.rivomesh.platform;

import io.github.rivomesh.api.RestrictedJdbcQueryProvider;
import io.github.rivomesh.api.SqlTokens;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/** Parses the small SQL subset exposed to query users and emits SQL from typed, allowlisted tokens. */
final class BoundedSelect {
    static final int MAX_ROWS = Math.clamp(Integer.getInteger("rivomesh.query.maxRows", 200), 1, 1000);
    static final int MAX_COLUMNS = 32;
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
    private static final Set<String> WRITE_COMMANDS = Set.of(
            "INSERT", "UPDATE", "DELETE", "MERGE", "REPLACE", "TRUNCATE", "CREATE", "ALTER", "DROP",
            "RENAME", "GRANT", "REVOKE");
    private static final Pattern AND = Pattern.compile("\\s+AND\\s+", Pattern.CASE_INSENSITIVE);

    enum Type {
        BOOLEAN(RestrictedJdbcQueryProvider.Type.BOOLEAN),
        INTEGER(RestrictedJdbcQueryProvider.Type.INTEGER),
        BIGINT(RestrictedJdbcQueryProvider.Type.BIGINT),
        TEXT(RestrictedJdbcQueryProvider.Type.TEXT);

        private final RestrictedJdbcQueryProvider.Type queryType;

        Type(RestrictedJdbcQueryProvider.Type queryType) {
            this.queryType = queryType;
        }

        void validate(Object value) {
            validate(value, MAX_CELL_CODE_POINTS);
        }

        void validate(Object value, int maxTextCodePoints) {
            boolean valid = switch (this) {
                case BOOLEAN -> value instanceof Boolean;
                case INTEGER -> value instanceof Integer;
                case BIGINT -> value instanceof Integer || value instanceof Long;
                case TEXT -> value instanceof String text && text.length() <= 2 * maxTextCodePoints
                        && text.codePointCount(0, text.length()) <= maxTextCodePoints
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

    }

    record Column(Type type, boolean redacted) {
        Column {
            if (type == null) throw new IllegalArgumentException("Query columns need a supported type");
        }
    }

    record Selection(String name, Column column) {}

    record Filter(Selection selection, Object value) {}

    final PgReadQuery.Plan plan;
    private final Table table;
    private final List<Selection> selections;
    private final List<Filter> filters;
    private final int limit;

    private BoundedSelect(Table table, List<Selection> selections, List<Filter> filters, int limit) {
        this.plan = null;
        this.table = table;
        this.selections = List.copyOf(selections);
        this.filters = List.copyOf(filters);
        this.limit = limit;
    }

    private BoundedSelect(PgReadQuery.Plan plan, int limit) {
        this.plan = plan;
        this.table = plan.inputs().getFirst().table();
        this.selections = plan.columns();
        this.filters = plan.filters();
        this.limit = limit;
    }

    static BoundedSelect parse(String sql, List<?> parameters, int limit, Map<Table, Map<String, Column>> tables) {
        return parse(sql, parameters, limit, tables::get);
    }

    static BoundedSelect parse(String sql, List<?> parameters, int limit,
                               java.util.function.Function<Table, Map<String, Column>> lookup) {
        return parse(sql, parameters, limit, lookup, false);
    }

    static BoundedSelect parse(String sql, List<?> parameters, int limit,
                               java.util.function.Function<Table, Map<String, Column>> lookup, boolean expanded) {
        if (sql == null || sql.length() > MAX_SQL_LENGTH || parameters == null || parameters.size() > (expanded ? 16 : MAX_PREDICATES)
                || limit < 1 || limit > MAX_ROWS) {
            throw new ConnectionQuery.Failure(ConnectionQuery.Code.INVALID);
        }
        var match = SELECT.matcher(sql);
        if (!match.matches()) {
            // Classification only affects the diagnostic. The SELECT grammar still controls execution.
            boolean statementStart = true;
            for (var token : SqlTokens.read(sql, false, false, false)) {
                if (token.depth() != 0) continue;
                if (statementStart && WRITE_COMMANDS.contains(token.text()))
                    throw new ConnectionQuery.Failure(ConnectionQuery.Code.READ_ONLY);
                statementStart = ";".equals(token.text());
            }
            if (expanded) return new BoundedSelect(PgReadQuery.compile(sql, parameters, lookup), limit);
            throw new ConnectionQuery.Failure(ConnectionQuery.Code.INVALID);
        }
        var table = new Table(normalize(match.group(2)), normalize(match.group(3)));
        var allowed = lookup.apply(table);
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
    List<Object> parameters() { return filters.stream().map(Filter::value).toList(); }

    RestrictedJdbcQueryProvider.Select restrictedSelect() {
        if (plan != null) return plan.inputs().getFirst().check();
        return new RestrictedJdbcQueryProvider.Select(table.schema(), table.name(),
                selections.stream().map(BoundedSelect::restrictedColumn).toList(),
                filters.stream().map(Filter::selection).map(BoundedSelect::restrictedColumn).toList(),
                MAX_CELL_CODE_POINTS);
    }

    static RestrictedJdbcQueryProvider.Column restrictedColumn(Selection selection) {
        return new RestrictedJdbcQueryProvider.Column(selection.name(), selection.column().type().queryType,
                selection.column().redacted());
    }

    List<Integer> predicateUtf16Bytes() {
        return filters.stream().map(filter -> filter.value() instanceof String text
                ? text.length() * Character.BYTES : 0).toList();
    }

    void bind(PreparedStatement statement) throws SQLException {
        int index = bindFilters(statement, 1);
        statement.setInt(index, limit + 1);
    }

    void bindLimitFirst(PreparedStatement statement) throws SQLException {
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
}
