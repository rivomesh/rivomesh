package io.github.rivomesh.platform;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/** Adds a row limit only to a single SELECT with a clear outer query boundary. */
final class WorkspaceSelectLimit {
    private static final Set<String> MYSQL_SYNTAX = Set.of("MYSQL", "POLARDB", "MARIADB", "PERCONA_SERVER", "TIDB", "OCEANBASE", "DORIS", "GBASE_8A");
    private static final Set<String> PG_SYNTAX = Set.of("POSTGRESQL", "OPENGAUSS", "GAUSSDB", "KINGBASE", "GBASE_8C");
    private static final Set<String> ROW_CLAUSES = Set.of("LIMIT", "FETCH", "OFFSET", "TOP", "FIRST", "SKIP");
    private static final Set<String> COMMANDS = Set.of("INSERT", "UPDATE", "DELETE", "MERGE", "TRUNCATE",
            "ALTER", "DROP", "CREATE", "REPLACE", "GRANT", "REVOKE", "CALL", "EXECUTE", "EXEC", "COPY", "SET", "GO");
    private static final Set<String> STATE_CHANGING_FUNCTIONS = Set.of(
            "PG_CREATE_LOGICAL_REPLICATION_SLOT", "PG_CREATE_PHYSICAL_REPLICATION_SLOT", "PG_DROP_REPLICATION_SLOT",
            "PG_LOGICAL_SLOT_GET_CHANGES", "PG_LOGICAL_SLOT_GET_BINARY_CHANGES", "PG_REPLICATION_SLOT_ADVANCE",
            "NEXTVAL", "SETVAL", "GET_LOCK", "RELEASE_LOCK");
    private static final Set<String> SET_OPERATIONS = Set.of("UNION", "INTERSECT", "EXCEPT", "MINUS");
    private static final Set<String> QUERY_SIDE_CLAUSES = Set.of("INTO", "FOR", "LOCK", "PROCEDURE");
    private static final Set<String> SELECT_MODIFIERS = Set.of("DISTINCT", "ALL");

    private record Token(String text, int start, int end, int depth) {}
    record Prepared(String sql, Integer automaticLimit) {}

    private WorkspaceSelectLimit() {}

    static String db2Statement(String sql) {
        List<Token> words = tokens(sql, "IBM_DB2");
        if (words.isEmpty()) return sql;
        Token end = words.getLast();
        if (!";".equals(end.text) || end.depth != 0
                || words.stream().filter(token -> token.depth == 0 && ";".equals(token.text)).count() != 1)
            return sql;
        return sql.substring(0, end.start) + sql.substring(end.end);
    }

    static Prepared prepare(String sql, String product, int limit) {
        var original = new Prepared(sql, null);
        var tokens = tokens(sql, product);
        if (tokens.isEmpty() || tokens.stream().anyMatch(token -> STATE_CHANGING_FUNCTIONS.contains(token.text))) return original;
        var outer = tokens.stream().filter(token -> token.depth == 0).toList();
        int size = outer.size();
        if (size == 0) return original;
        if (";".equals(outer.getLast().text)) size--;
        if (size < 2) return original;
        var statement = outer.subList(0, size);
        if (tokens.stream().filter(token -> ";".equals(token.text)).count() > outer.size() - size) return original;

        int select = 0;
        if ("WITH".equals(statement.getFirst().text)) {
            while (select < size && !"SELECT".equals(statement.get(select).text)) select++;
        }
        if (select >= size - 1 || !"SELECT".equals(statement.get(select).text)) return original;
        int start = statement.get(select).start;
        // Data-changing CTEs and scripts must run as supplied.
        if (tokens.stream().anyMatch(token -> token.start < start && COMMANDS.contains(token.text))) return original;
        var query = statement.subList(select + 1, size);
        boolean prefix = "SQLSERVER".equals(product) || "GBASE_8S".equals(product);
        for (int i = 0; i < query.size(); i++) {
            String word = query.get(i).text;
            boolean call = i + 1 < query.size() && "(".equals(query.get(i + 1).text);
            if (ROW_CLAUSES.contains(word) || QUERY_SIDE_CLAUSES.contains(word) || COMMANDS.contains(word) && !call
                    || prefix && SET_OPERATIONS.contains(word) || "SQLSERVER".equals(product) && "@".equals(word))
                return original;
        }

        String clause;
        int insertion;
        if (prefix) {
            Token next = query.getFirst();
            if (SELECT_MODIFIERS.contains(next.text) && query.size() < 2) return original;
            if ("GBASE_8S".equals(product) && SELECT_MODIFIERS.contains(next.text)) return original;
            insertion = SELECT_MODIFIERS.contains(next.text) ? next.end : statement.get(select).end;
            clause = "SQLSERVER".equals(product) ? " TOP (" + limit + ")" : " FIRST " + limit;
            if (!Character.isWhitespace(sql.charAt(insertion))) clause += " ";
        } else {
            insertion = statement.getLast().end;
            if ("CLICKHOUSE".equals(product)) {
                for (int i = 1; i < query.size() - 1; i++) {
                    Token token = query.get(i);
                    if (("FORMAT".equals(token.text) && "JSONCOMPACT".equals(query.get(i + 1).text))
                            || ("SETTINGS".equals(token.text) && i + 2 < query.size() && "=".equals(query.get(i + 2).text))) {
                        insertion = query.get(i - 1).end;
                        break;
                    }
                }
                if (query.size() >= 2 && "FORMAT".equals(query.get(query.size() - 2).text)
                        && !"JSONCOMPACT".equals(query.getLast().text)) return original;
            }
            clause = switch (product) {
                case "ORACLE", "DM", "IBM_DB2" -> " FETCH FIRST " + limit + " ROWS ONLY";
                default -> " LIMIT " + limit;
            };
        }
        return new Prepared(sql.substring(0, insertion) + clause + sql.substring(insertion), limit);
    }

    record ScopedSelect(Prepared statement, String object) { }

    static Prepared nativeSnapshotSelect(String sql, int limit, String errorPrefix, java.util.function.Predicate<String> allowed) {
        return scopedSelect(sql, limit, errorPrefix, allowed).statement();
    }

    static ScopedSelect parquetSelect(String sql, int limit) {
        return scopedSelect(sql, limit, "PARQUET", io.github.rivomesh.cdc.ParquetFiles::fileIdentifier);
    }

    private static ScopedSelect scopedSelect(String sql, int limit, String product, java.util.function.Predicate<String> allowed) {
        var parsed = tokens(sql, product);
        if (parsed.isEmpty() || !"SELECT".equals(parsed.getFirst().text)
                || parsed.stream().anyMatch(t -> COMMANDS.contains(t.text) || QUERY_SIDE_CLAUSES.contains(t.text)
                        || SET_OPERATIONS.contains(t.text) || STATE_CHANGING_FUNCTIONS.contains(t.text))
                || parsed.stream().filter(t -> "SELECT".equals(t.text)).count() != 1
                || parsed.stream().filter(t -> "FROM".equals(t.text)).count() != 1)
            throw new IllegalArgumentException(product + "_WORKSPACE_SELECT_REQUIRED");
        var outer = parsed.stream().filter(token -> token.depth == 0).toList();
        int from = 0;
        while (from < outer.size() && !"FROM".equals(outer.get(from).text)) from++;
        if (from + 1 >= outer.size()) throw new IllegalArgumentException(product + "_WORKSPACE_SELECT_REQUIRED");
        var table = outer.get(from + 1);
        String name = sql.substring(table.start, table.end);
        if (table.text.isEmpty() && name.length() >= 2 && (name.charAt(0) == '"' || name.charAt(0) == '`'))
            name = name.substring(1, name.length() - 1);
        if (!allowed.test(name)
                || from + 2 < outer.size() && !Set.of("WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", ";").contains(outer.get(from + 2).text))
            throw new IllegalArgumentException(product + "_WORKSPACE_INDEX_REQUIRED");
        int finalToken = ";".equals(outer.getLast().text) ? outer.size() - 2 : outer.size() - 1;
        if (parsed.stream().filter(t -> ";".equals(t.text)).count() != (finalToken == outer.size() - 2 ? 1 : 0))
            throw new IllegalArgumentException(product + "_WORKSPACE_SELECT_REQUIRED");
        var limits = outer.stream().filter(t -> "LIMIT".equals(t.text)).toList();
        if (limits.isEmpty()) return new ScopedSelect(new Prepared(sql.substring(0, outer.get(finalToken).end) + " LIMIT " + limit, limit), name);
        if (limits.size() != 1 || finalToken < 1 || !limits.getFirst().equals(outer.get(finalToken - 1))
                || !outer.get(finalToken).text.matches("[1-9][0-9]{0,8}"))
            throw new IllegalArgumentException(product + "_WORKSPACE_SELECT_REQUIRED");
        int requested = Integer.parseInt(outer.get(finalToken).text);
        if (requested > limit) return new ScopedSelect(new Prepared(sql.substring(0, outer.get(finalToken).start) + limit, limit), name);
        return new ScopedSelect(new Prepared(sql.substring(0, outer.get(finalToken).end), null), name);
    }

    private static List<Token> tokens(String sql, String product) {
        List<Token> result = new ArrayList<>();
        boolean mysql = MYSQL_SYNTAX.contains(product);
        boolean pg = PG_SYNTAX.contains(product);
        int depth = 0;
        for (int pos = 0; pos < sql.length();) {
            int start = pos;
            char value = sql.charAt(pos);
            if (Character.isWhitespace(value)) {
                pos++;
                continue;
            }
            if ((sql.startsWith("--", pos) && (!mysql || pos + 2 == sql.length()
                    || Character.isWhitespace(sql.charAt(pos + 2)) || Character.isISOControl(sql.charAt(pos + 2))))
                    || mysql && value == '#') {
                while (pos < sql.length() && sql.charAt(pos) != '\n' && sql.charAt(pos) != '\r') pos++;
                continue;
            }
            if (sql.startsWith("/*", pos)) {
                if (sql.startsWith("/*!", pos) || sql.regionMatches(true, pos, "/*M!", 0, 4)) return List.of();
                pos = commentEnd(sql, pos, pg || "SQLSERVER".equals(product));
                if (pos < 0) return List.of();
                continue;
            }
            String token;
            if (value == '\'' || value == '"' || value == '`' || value == '[' && "SQLSERVER".equals(product)) {
                // Dialects and session options disagree on backslash escapes and alternate quote syntax.
                if (value == '\'' && !result.isEmpty() && Set.of("Q", "NQ").contains(result.getLast().text)
                        && result.getLast().end == start) return List.of();
                pos = quotedEnd(sql, pos, value == '[' ? ']' : value);
                token = "";
            } else if (value == '$' && pg) {
                int tagEnd = sql.indexOf('$', pos + 1);
                String tag = tagEnd < 0 ? "" : sql.substring(pos + 1, tagEnd);
                if (tagEnd < 0 || !tag.isEmpty() && !tag.matches("[A-Za-z_][A-Za-z_0-9]*")) return List.of();
                String delimiter = sql.substring(pos, tagEnd + 1);
                int end = sql.indexOf(delimiter, tagEnd + 1);
                pos = end < 0 ? -1 : end + delimiter.length();
                token = "";
            } else if (Character.isLetterOrDigit(value) || value == '_') {
                pos++;
                while (pos < sql.length() && (Character.isLetterOrDigit(sql.charAt(pos))
                        || sql.charAt(pos) == '_' || sql.charAt(pos) == '$')) pos++;
                token = sql.substring(start, pos).toUpperCase(Locale.ROOT);
            } else {
                pos++;
                token = String.valueOf(value);
            }
            if (pos < 0) return List.of();
            if (value == ')' && --depth < 0) return List.of();
            result.add(new Token(token, start, pos, depth));
            if (value == '(') depth++;
        }
        return depth == 0 ? result : List.of();
    }

    private static int quotedEnd(String sql, int start, char quote) {
        for (int pos = start + 1; pos < sql.length(); pos++) {
            if (sql.charAt(pos) == '\\') return -1;
            if (sql.charAt(pos) != quote) continue;
            if (pos + 1 == sql.length() || sql.charAt(pos + 1) != quote) return pos + 1;
            pos++;
        }
        return -1;
    }

    private static int commentEnd(String sql, int start, boolean nested) {
        int depth = 1;
        for (int pos = start + 2; pos < sql.length() - 1; pos++) {
            if (sql.startsWith("*/", pos)) {
                if (--depth == 0) return pos + 2;
                pos++;
            } else if (sql.startsWith("/*", pos)) {
                if (!nested) return -1;
                depth++;
                pos++;
            }
        }
        return -1;
    }
}
