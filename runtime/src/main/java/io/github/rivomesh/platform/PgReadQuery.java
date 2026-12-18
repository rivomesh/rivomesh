package io.github.rivomesh.platform;

import io.github.rivomesh.api.RestrictedJdbcQueryProvider;
import java.util.*;
import java.util.function.Function;
import java.util.regex.Pattern;

import static io.github.rivomesh.platform.BoundedSelect.*;
import static io.github.rivomesh.platform.ConnectionQuery.Code.*;

/** Restricted PostgreSQL-family grammar. Never forward input SQL, even for nested queries. */
final class PgReadQuery {
    record Input(Table table, RestrictedJdbcQueryProvider.Select check) {}
    record Plan(String sql, List<Selection> columns, List<Filter> filters, List<Input> inputs) {}
    private record Block(String sql, List<Selection> columns) {}
    private record Expression(String sql, Selection field) {
        Expression visible() {
            if (field.column().redacted()) throw new ConnectionQuery.Failure(FORBIDDEN);
            return this;
        }
    }
    private record Projection(String qualifier, String name, String aggregate, String alias) {}
    private record Relation(String sql, Map<String, Column> columns, Table table) {}

    private static final Pattern TOKEN = Pattern.compile(
            "\\s+|[a-zA-Z_][a-zA-Z_0-9]*|\"[a-z_][a-z_0-9]*\"|'(?:[^']++|'')*+'|-?[0-9]+|<>|!=|<=|>=|[.,*?()=<>;]");
    private static final Set<String> CLAUSES = Set.of("from","where","group","having","order","limit","offset",
            "join","inner","left","right","full","on","union","into","for","cross","as","and","or");
    private static final Set<String> AGG = Set.of("count","sum","min","max","avg");
    private final List<String> tokens = new ArrayList<>();
    private final List<?> parameters;
    private final Function<Table, Map<String, Column>> lookup;
    private final Map<Table, Map<String, Column>> catalog = new LinkedHashMap<>();
    private final Map<Table, Map<String, Column>> used = new LinkedHashMap<>();
    private final Map<String, Block> ctes = new LinkedHashMap<>();
    private final List<Filter> filters = new ArrayList<>();
    private int pos, parameter, blocks, predicates, relations;

    private PgReadQuery(String sql, List<?> parameters, Function<Table, Map<String, Column>> lookup) {
        this.parameters = parameters;
        this.lookup = lookup;
        var matcher = TOKEN.matcher(sql);
        int end = 0;
        while (matcher.find()) {
            require(matcher.start() == end && tokens.size() < 1024);
            end = matcher.end();
            String value = matcher.group();
            if (!value.isBlank()) tokens.add(value.startsWith("'") ? value : value.toLowerCase(Locale.ROOT));
        }
        require(end == sql.length());
    }

    static Plan compile(String sql, List<?> values, Function<Table, Map<String, Column>> lookup) {
        return new PgReadQuery(sql, values, lookup).compile();
    }

    private Plan compile() {
        var with = new StringJoiner(", ", "WITH ", " ").setEmptyValue("");
        if (take("with")) {
            do {
                String name = id();
                expect("as");
                Block body = nested();
                require(ctes.putIfAbsent(name, body) == null);
                with.add(quote(name) + " AS (" + body.sql + ")");
            } while (take(","));
        }
        Block result = block();
        take(";");
        require(pos == tokens.size() && parameter == parameters.size() && !catalog.isEmpty());
        var inputs = new ArrayList<Input>();
        catalog.forEach((table, available) -> {
            var columns = used.get(table);
            // COUNT(*) still needs a verified, locked relation.
            if (columns.isEmpty()) {
                var first = available.entrySet().iterator().next();
                columns.put(first.getKey(), first.getValue());
            }
            var check = columns.entrySet().stream()
                    .map(e -> restrictedColumn(new Selection(e.getKey(), e.getValue()))).toList();
            inputs.add(new Input(table,new RestrictedJdbcQueryProvider.Select(
                    table.schema(),table.name(),check,List.of(),MAX_CELL_CODE_POINTS)));
        });
        var output = new StringJoiner(", ");
        for (var column : result.columns) {
            output.add("pg_catalog.left(r." + quote(column.name()) + "::pg_catalog.text, "
                    + (MAX_CELL_CODE_POINTS + 1) + ")");
        }
        return new Plan(with + "SELECT " + output + " FROM (" + result.sql + ") r LIMIT ?",
                result.columns, List.copyOf(filters), List.copyOf(inputs));
    }

    private Block nested() {
        expect("(");
        Block body = block();
        expect(")");
        return body;
    }

    private Block block() {
        require(++blocks <= 8);
        expect("select");
        boolean distinct = take("distinct");
        var projections = new ArrayList<Projection>();
        do {
            projections.add(projection(true));
        } while (take(","));
        expect("from");
        var scope = new Scope();
        var from = new StringBuilder(" FROM ").append(scope.source());
        while (at("join","inner","left","right","full")) {
            String kind = at("join") ? "inner" : next();
            expect("join");
            from.append(" ").append(kind).append(" JOIN ").append(scope.source());
            expect("on");
            from.append(" ON ").append(scope.conditions(0,false));
        }
        var outputs = new LinkedHashMap<String, Expression>();
        for (var item : projections) {
            if (item.name.equals("*") && item.aggregate == null) {
                require(item.alias == null);
                for (var alias : scope.sources.keySet()) {
                    if (item.qualifier != null && !item.qualifier.equals(alias)) continue;
                    for (var name : new TreeSet<>(scope.sources.get(alias).columns.keySet())) {
                        add(outputs,scope.column(alias,name),name);
                    }
                }
                require(item.qualifier == null || scope.sources.containsKey(item.qualifier));
            } else {
                var value = scope.resolve(item);
                add(outputs,value,item.alias == null ? value.field.name() : item.alias);
            }
        }
        var fields = new StringJoiner(", ");
        outputs.forEach((name,value) -> fields.add((value.field.column().redacted()
                ? "NULL::pg_catalog.text" : value.sql) + " AS " + quote(name)));
        if (take("where")) from.append(" WHERE ").append(scope.conditions(0,false));
        if (take("group")) {
            expect("by");
            var grouping = new StringJoiner(", ");
            do { grouping.add(scope.reference().visible().sql); } while (take(","));
            from.append(" GROUP BY ").append(grouping);
        }
        if (take("having")) from.append(" HAVING ").append(scope.conditions(0,true));
        if (take("order")) {
            expect("by");
            var ordering = new StringJoiner(", ");
            do {
                String field = outputs.containsKey(unquote(peek())) && !look(1).equals(".") && !look(1).equals("(")
                        ? quote(outputs.get(id()).visible().field.name()) : scope.resolve(projection(false)).visible().sql;
                ordering.add(field + (take("desc") ? " DESC" : take("asc") ? " ASC" : ""));
            } while (take(","));
            from.append(" ORDER BY ").append(ordering);
        }
        if (take("limit")) from.append(" LIMIT ").append(number(MAX_ROWS));
        if (take("offset")) from.append(" OFFSET ").append(number(1_000_000));
        return new Block("SELECT " + (distinct ? "DISTINCT " : "") + fields + from,
                outputs.values().stream().map(Expression::field).toList());
    }

    private static void add(Map<String,Expression> outputs, Expression value, String name) {
        require(outputs.size() < 64 && outputs.putIfAbsent(name,
                new Expression(value.sql,new Selection(name,value.field.column()))) == null);
    }

    private Projection projection(boolean alias) {
        String function = null;
        if (AGG.contains(peek()) && look(1).equals("(")) {
            function = next();
            expect("(");
        }
        String qualifier = null;
        String name = take("*") ? "*" : id();
        if (!name.equals("*") && take(".")) {
            qualifier = name;
            name = take("*") ? "*" : id();
        }
        if (function != null) expect(")");
        return new Projection(qualifier,name,function,alias ? alias(null) : null);
    }

    private String alias(String fallback) {
        if (take("as")) return id();
        return identifier(peek()) && !CLAUSES.contains(peek()) || peek().startsWith("\"") ? id() : fallback;
    }

    private final class Scope {
        final Map<String,Relation> sources = new LinkedHashMap<>();

        String source() {
            require(++relations <= 12);
            String name = null;
            Relation relation;
            if (at("(")) relation = derived(nested(),null);
            else {
                name = id();
                if (take(".")) {
                    Table table = new Table(name,id());
                    name = table.name();
                    var columns = catalog.computeIfAbsent(table,lookup);
                    if (columns == null || columns.isEmpty()) throw new ConnectionQuery.Failure(FORBIDDEN);
                    used.computeIfAbsent(table,t -> new LinkedHashMap<>());
                    relation = new Relation("ONLY " + quote(table.schema()) + "." + quote(name),columns,table);
                } else {
                    require(ctes.containsKey(name));
                    relation = derived(ctes.get(name),name);
                }
            }
            String alias = alias(name);
            require(alias != null && sources.putIfAbsent(alias,relation) == null);
            return relation.sql + " AS " + quote(alias);
        }

        Relation derived(Block block, String name) {
            var columns = new LinkedHashMap<String,Column>();
            block.columns.forEach(field -> columns.put(field.name(),field.column()));
            return new Relation(name == null ? "(" + block.sql + ")" : quote(name), columns,null);
        }

        Expression column(String qualifier, String name) {
            Expression result = null;
            for (var entry : sources.entrySet()) {
                if (qualifier != null && !qualifier.equals(entry.getKey())) continue;
                var source = entry.getValue();
                var type = source.columns.get(name);
                if (type == null) continue;
                require(result == null);
                if (source.table != null) used.get(source.table).put(name,type);
                result = new Expression(quote(entry.getKey()) + "." + quote(name),new Selection(name,type));
            }
            if (result == null) throw new ConnectionQuery.Failure(FORBIDDEN);
            return result;
        }

        Expression reference() {
            String name = id();
            return take(".") ? column(name,id()) : column(null,name);
        }

        Expression resolve(Projection p) {
            if (p.aggregate == null) return column(p.qualifier,p.name);
            String argument = "*";
            Type type = Type.BIGINT;
            if (p.name.equals("*")) require(p.aggregate.equals("count") && p.qualifier == null);
            else {
                Expression field = column(p.qualifier,p.name).visible();
                argument = field.sql;
                if (!p.aggregate.equals("count")) {
                    type = field.field.column().type();
                    if (Set.of("sum","avg").contains(p.aggregate)) {
                        require(type == Type.INTEGER || type == Type.BIGINT);
                        type = Type.BIGINT;
                    }
                }
            }
            return new Expression("pg_catalog." + p.aggregate + "(" + argument + ")",
                    new Selection(p.aggregate,new Column(type,false)));
        }

        String conditions(int depth, boolean having) {
            require(depth < 8);
            var sql = new StringBuilder();
            do {
                require(++predicates <= 32);
                if (take("(")) {
                    sql.append("(").append(conditions(depth + 1,having)).append(")");
                    expect(")");
                } else {
                    Expression left = (having ? resolve(projection(false)) : reference()).visible();
                    sql.append(left.sql).append(" ").append(compare(left.field));
                }
                if (!at("and","or")) break;
                sql.append(" ").append(next()).append(" ");
            } while (true);
            return sql.toString();
        }

        String compare(Selection field) {
            if (take("is")) {
                boolean not = take("not");
                expect("null");
                return not ? "IS NOT NULL" : "IS NULL";
            }
            String prefix = take("not") ? "NOT " : "";
            if (take("in")) {
                if (look(1).equals("select")) {
                    Block sub = nested();
                    require(sub.columns.size() == 1 && !sub.columns.getFirst().column().redacted());
                    return prefix + "IN (" + sub.sql + ")";
                }
                expect("(");
                var list = new StringJoiner(", ");
                do { list.add(value(field)); } while (take(","));
                expect(")");
                return prefix + "IN (" + list + ")";
            }
            if (take("between")) {
                String lower = value(field);
                expect("and");
                return prefix + "BETWEEN " + lower + " AND " + value(field);
            }
            if (take("like")) {
                require(field.column().type() == Type.TEXT);
                return prefix + "LIKE " + value(field);
            }
            require(prefix.isEmpty() && at("=","<>","!=","<",">","<=",">="));
            String operator = next();
            String right = identifier(peek()) && !at("true","false") || peek().startsWith("\"")
                    ? reference().visible().sql : value(field);
            return operator + " " + right;
        }
    }

    private String value(Selection field) {
        require(filters.size() < 64);
        String token = next();
        Object value;
        if (token.equals("?")) {
            require(parameter < parameters.size());
            value = parameters.get(parameter++);
        } else if (token.startsWith("'")) value = token.substring(1,token.length()-1).replace("''","'");
        else if (token.equals("true") || token.equals("false")) value = Boolean.valueOf(token);
        else {
            try {
                if (field.column().type() == Type.INTEGER) value = Integer.valueOf(token);
                else value = Long.valueOf(token);
            } catch (NumberFormatException invalid) { throw new ConnectionQuery.Failure(INVALID); }
        }
        field.column().type().validate(value);
        filters.add(new Filter(field,value));
        return "?";
    }

    private int number(int max) {
        String token = next();
        require(token.matches("[0-9]{1,7}"));
        int value = Integer.parseInt(token);
        require(value <= max);
        return value;
    }

    private String peek() { return look(0); }
    private String look(int offset) { return pos + offset < tokens.size() ? tokens.get(pos + offset) : ""; }
    private boolean at(String... values) { return Arrays.asList(values).contains(peek()); }
    private String next() { require(pos < tokens.size()); return tokens.get(pos++); }
    private boolean take(String value) {
        if (!peek().equals(value)) return false;
        pos++;
        return true;
    }
    private void expect(String value) { require(take(value)); }
    private String id() {
        String name = unquote(next());
        require(identifier(name));
        return name;
    }
    private static String unquote(String token) { return token.startsWith("\"") ? token.substring(1,token.length()-1) : token; }
    private static String quote(String name) {
        require(identifier(name));
        return "\"" + name + "\"";
    }
    private static void require(boolean valid) {
        if (!valid) throw new ConnectionQuery.Failure(INVALID);
    }
}
