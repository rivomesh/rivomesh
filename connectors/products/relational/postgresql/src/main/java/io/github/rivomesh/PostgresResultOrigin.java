package io.github.rivomesh;

import io.github.rivomesh.api.WorkspaceExtension;
import org.postgresql.PGResultSetMetaData;

import java.sql.*;
import java.util.*;

/** Deliberately small PostgreSQL grammar. Unrecognized syntax stays read-only. */
public final class PostgresResultOrigin implements WorkspaceExtension.Lineage {
    @Override public Descriptor descriptor() {
        return new Descriptor(PostgresqlTargetProvider.PRODUCT, "result.origin", 1, View.TABLE, Set.of(Action.QUERY), 500);
    }

    private static Origin denied(String reason) { return new Origin(null,null,null,List.of(),reason); }

    @Override public Origin inspect(Connection connection, ResultSetMetaData metadata, String sql) throws SQLException {
        if (!(metadata instanceof PGResultSetMetaData pg) || sql == null || sql.length() > 8192)
            return denied("UNVERIFIED_RESULT");
        var parser = new Projection(sql);
        if (!parser.parse()) return denied("UNSUPPORTED_SELECT");
        int count = metadata.getColumnCount();
        if (count < 1 || count > 64 || !parser.names.isEmpty() && parser.names.size() != count)
            return denied("PROJECTION");
        var seen = new HashSet<String>();
        for (int i = 1; i <= count; i++) {
            String name = pg.getBaseColumnName(i);
            if (!parser.schema.equals(pg.getBaseSchemaName(i)) || !parser.table.equals(pg.getBaseTableName(i))
                    || name == null || name.isBlank() || !seen.add(name) || !name.equals(metadata.getColumnLabel(i))
                    || !parser.names.isEmpty() && !name.equals(parser.names.get(i-1))) return denied("PROJECTION");
        }
        var types = new HashMap<String,Integer>();
        String key = null;
        try (var stmt = connection.prepareStatement("""
                SELECT a.attname, a.atttypid, a.attnum = k.indkey[0], a.attgenerated, a.attidentity
                FROM pg_catalog.pg_namespace n
                JOIN pg_catalog.pg_class t ON t.relnamespace = n.oid
                JOIN pg_catalog.pg_attribute a ON a.attrelid = t.oid
                JOIN pg_catalog.pg_index k ON k.indrelid = t.oid AND k.indisprimary
                WHERE n.nspname = ? AND t.relname = ? AND t.relkind = 'r' AND t.relpersistence = 'p'
                  AND NOT t.relispartition AND NOT t.relhassubclass AND NOT t.relrowsecurity AND NOT t.relhasrules
                  AND k.indisvalid AND k.indimmediate AND k.indnkeyatts = 1
                  AND a.attnum > 0 AND NOT a.attisdropped
                LIMIT 65
                """)) {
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
                        default -> Types.OTHER;
                    };
                    if (type == Types.OTHER || !rows.getString(4).isEmpty() || !rows.getString(5).isEmpty())
                        return denied("UNSUPPORTED_COLUMN");
                    if (rows.getBoolean(3)) key = name;
                    types.put(name,type);
                }
            }
        }
        if (key == null || !seen.contains(key) || types.get(key) == Types.VARCHAR) return denied("PRIMARY_KEY");
        if (!seen.equals(types.keySet())) return denied("INCOMPLETE_ROW");
        var columns = new ArrayList<Column>();
        for (int i = 1; i <= count; i++) {
            String name = pg.getBaseColumnName(i);
            int type = metadata.getColumnType(i);
            if (type != types.get(name)) return denied("TYPE_CHANGED");
            columns.add(new Column(i-1,name,type,key.equals(name),!key.equals(name)));
        }
        return new Origin(connection.getCatalog(),parser.schema,parser.table,columns,null);
    }

    private static final class Projection {
        final String sql;
        final List<String> names = new ArrayList<>();
        int pos;
        String schema, table;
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
            if (clause.equals("limit")) {
                spaces();
                int start = pos;
                while (peek() >= '0' && peek() <= '9') pos++;
                if (start == pos) return false;
            } else if (!clause.isEmpty()) return false;
            symbol(';');
            spaces();
            return pos == sql.length();
        }
    }
}
