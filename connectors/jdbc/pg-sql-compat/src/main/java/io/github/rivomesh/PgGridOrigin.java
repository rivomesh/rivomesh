package io.github.rivomesh;

import io.github.rivomesh.api.WorkspaceExtension;
import io.github.rivomesh.api.JdbcWorkspaceWriteProvider;


import java.sql.*;
import java.util.*;

/** Deliberately small PostgreSQL grammar. Unrecognized syntax stays read-only. */
abstract class PgGridOrigin implements WorkspaceExtension.Lineage {
    record Base(String schema, String table, String column) {}
    abstract Base base(ResultSetMetaData metadata, int index) throws SQLException;
    abstract JdbcWorkspaceWriteProvider.Identity verify(Connection connection, JdbcWorkspaceWriteProvider.Table table, java.util.Set<String> insertOnly)
            throws SQLException;

    boolean supports(PgGridType type) { return !type.vendorOnly(); }

    private boolean matchesType(ResultSetMetaData meta,int index,int expected) throws SQLException {
        var type = PgGridType.byJdbc(expected);
        if (type == null) return meta.getColumnType(index)==expected;
        String name = meta.getColumnTypeName(index);
        return type.cast.equalsIgnoreCase(name) || type == PgGridType.TEXT_ARRAY && "_text".equalsIgnoreCase(name);
    }

    String indexWidth() { return "indnkeyatts"; }

    private int additionalType(int oid) {
        var type = PgGridType.byOid(oid);
        return type != null && supports(type) ? type.jdbc : Types.NULL;
    }

    private static Origin denied(String reason) { return new Origin(null,null,null,List.of(),reason); }

    @Override public Origin inspectRestricted(Connection connection,
            io.github.rivomesh.api.RestrictedJdbcQueryProvider.Select select, String sql) throws SQLException {
        if (select.columns().isEmpty() || !select.predicates().isEmpty()
                || select.columns().stream().anyMatch(column -> column.redacted())) return denied("PROJECTION");
        // Bounded projections cast values to text. Describe the same allowed columns without fetching rows.
        String fields = String.join(",",select.columns().stream().map(column -> quote(column.name())).toList());
        String describe = "SELECT " + fields + " FROM ONLY " + quote(select.schema()) + "." + quote(select.table()) + " LIMIT 0";
        try (var statement = connection.prepareStatement(describe)) {
            statement.setQueryTimeout(2);
            return inspect(connection,statement.getMetaData(),sql);
        }
    }

    private static String quote(String identifier) {
        if (!identifier.matches("[a-z_][a-z0-9_]{0,62}")) throw new IllegalArgumentException("INVALID_IDENTIFIER");
        return '"' + identifier + '"';
    }

    @Override public Origin inspect(Connection connection, ResultSetMetaData metadata, String sql) throws SQLException {
        if (sql == null || sql.length() > 8192)
            return denied("UNVERIFIED_RESULT");
        var parser = new Projection(sql);
        if (!parser.parse()) return denied("UNSUPPORTED_SELECT");
        int count = metadata.getColumnCount();
        if (count < 1 || count > 64 || !parser.names.isEmpty() && parser.names.size() != count)
            return denied("PROJECTION");
        var seen = new HashSet<String>();
        for (int i = 1; i <= count; i++) {
            var source = base(metadata,i);
            String name = source.column();
            if (!parser.schema.equals(source.schema()) || !parser.table.equals(source.table())
                    || name == null || name.isBlank() || !seen.add(name) || !name.equals(metadata.getColumnLabel(i))
                    || !parser.names.isEmpty() && !name.equals(parser.names.get(i-1))) return denied("PROJECTION");
        }
        if (!seen.containsAll(parser.orderColumns)) return denied("PROJECTION");
        var types = new HashMap<String,Integer>();
        String key = null;
        boolean writePrivilege = false;
        try (var stmt = connection.prepareStatement("""
                SELECT a.attname, a.atttypid, a.attnum = k.indkey[0],
                       pg_catalog.has_table_privilege(t.oid,'INSERT')
                       OR pg_catalog.has_table_privilege(t.oid,'UPDATE')
                       OR pg_catalog.has_table_privilege(t.oid,'DELETE')
                FROM pg_catalog.pg_namespace n
                JOIN pg_catalog.pg_class t ON t.relnamespace = n.oid
                JOIN pg_catalog.pg_attribute a ON a.attrelid = t.oid
                JOIN pg_catalog.pg_index k ON k.indrelid = t.oid AND k.indisprimary
                WHERE n.nspname = ? AND t.relname = ? AND t.relkind = 'r' AND t.relpersistence = 'p'
                  AND NOT t.relhassubclass AND NOT t.relhasrules
                  AND k.indisvalid AND k.indimmediate AND k.%s = 1
                  AND a.attnum > 0 AND NOT a.attisdropped
                LIMIT 65
                """.formatted(indexWidth()))) {
            stmt.setQueryTimeout(2);
            stmt.setString(1,parser.schema);
            stmt.setString(2,parser.table);
            try (var rows = stmt.executeQuery()) {
                while (rows.next()) {
                    String name = rows.getString(1);
                    int type = switch (rows.getInt(2)) {
                        case 20 -> Types.BIGINT;
                        case 23 -> Types.INTEGER;
                        case 25, 1043 -> Types.VARCHAR;
                        default -> additionalType(rows.getInt(2));
                    };
                    if (type == Types.NULL) {
                        for (int i=1;i<=count;i++)
                            if (name.equals(metadata.getColumnLabel(i))) return GridScalar.unsupported(metadata,i);
                        return denied("INCOMPLETE_ROW");
                    }
                    if (rows.getBoolean(3)) {
                        key = name;
                        writePrivilege = rows.getBoolean(4);
                    }
                    types.put(name,type);
                }
            }
        }
        if (key == null || !seen.contains(key) || !Set.of(Types.INTEGER,Types.BIGINT).contains(types.get(key))) return denied("PRIMARY_KEY");
        if (!seen.equals(types.keySet())) return denied("INCOMPLETE_ROW");
        var columns = new ArrayList<Column>();
        for (int i = 1; i <= count; i++) {
            String name = base(metadata,i).column();
            int type = types.get(name);
            if (!matchesType(metadata,i,type)) return denied("TYPE_CHANGED");
            columns.add(new Column(i-1,name,type,key.equals(name),!key.equals(name)));
        }
        var fields = new HashMap<String, JdbcWorkspaceWriteProvider.Type>();
        for (var column : columns) fields.put(column.name(), column.bindingType());
        var table = new JdbcWorkspaceWriteProvider.Table(parser.schema, parser.table, key, fields.remove(key), fields, true);
        try {
            var insertOnly = new HashSet<String>();
            var identity = verify(connection,table,insertOnly);
            columns.replaceAll(c -> insertOnly.contains(c.name())
                    ? new Column(c.ordinal(),c.name(),c.jdbcType(),c.key(),false,true) : c);
            return new Origin(connection.getCatalog(),parser.schema,parser.table,columns,null,writePrivilege ? identity : null);
        } catch (JdbcWorkspaceWriteProvider.Rejection unsupported) {
            return denied("UNSUPPORTED_TABLE");
        }
    }

    static final class Projection {
        final String sql;
        final List<String> names = new ArrayList<>();
        int pos;
        final List<String> orderColumns = new ArrayList<>();
        String schema, table, limit = "";
        Projection(String sql) { this.sql = sql; }
        char peek() { return pos == sql.length() ? 0 : sql.charAt(pos); }
        void spaces() { while (" \t\r\n".indexOf(peek()) >= 0) pos++; }
        boolean take(char c) {
            if (peek() != c) return false;
            pos++;
            return true;
        }
        boolean symbol(char c) { spaces(); return take(c); }
        String word() {
            spaces();
            int start = pos;
            while (peek() >= 'a' && peek() <= 'z' || peek() >= 'A' && peek() <= 'Z' || peek() == '_'
                    || pos > start && (peek() >= '0' && peek() <= '9' || peek() == '$')) pos++;
            return sql.substring(start,pos).toLowerCase(Locale.ROOT);
        }
        String name() {
            if (!symbol('"')) return word();
            var text = new StringBuilder();
            while (pos < sql.length()) {
                if (take('"')) {
                    if (!take('"')) return text.toString();
                    text.append('"');
                } else text.append(sql.charAt(pos++));
            }
            return "";
        }
        boolean parse() {
            if (!word().equals("select")) return false;
            if (!symbol('*')) do {
                String field = name();
                if (field.isEmpty() || names.size() >= 64) return false;
                names.add(field);
            } while (symbol(','));
            if (!word().equals("from")) return false;
            schema = name();
            if (schema.isEmpty() || !symbol('.')) return false;
            table = name();
            if (table.isEmpty()) return false;
            String clause = word();
            if (clause.equals("order")) {
                if (!word().equals("by")) return false;
                do {
                    String column = name();
                    if (column.isEmpty() || orderColumns.size() >= 64) return false;
                    orderColumns.add(column);
                    int direction = pos;
                    String token = word();
                    if (!token.equals("asc") && !token.equals("desc")) pos = direction;
                } while (symbol(','));
                clause = word();
            }
            if (clause.equals("limit")) {
                spaces();
                int start = pos;
                while (peek() >= '0' && peek() <= '9') pos++;
                if (start == pos) return false;
                limit = " LIMIT " + sql.substring(start,pos);
            } else if (!clause.isEmpty()) return false;
            symbol(';');
            spaces();
            return pos == sql.length();
        }
    }

    abstract static class Estimate implements io.github.rivomesh.api.WorkspaceExtension.Estimate {
        @Override public String estimate(String sql) {
            if (sql == null || sql.length()>8192) return null;
            var selection = new Projection(sql);
            if (!selection.parse() || !selection.orderColumns.isEmpty()) return null;
            String fields = selection.names.isEmpty() ? "*" : String.join(", ",
                    selection.names.stream().map(PgGridOrigin.Estimate::identifier).toList());
            return "EXPLAIN (ANALYZE FALSE, FORMAT TEXT) SELECT " + fields + " FROM "
                    + identifier(selection.schema) + "." + identifier(selection.table) + selection.limit;
        }

        private static String identifier(String name) {
            return "\"" + name.replace("\"","\"\"") + "\"";
        }
    }
}
