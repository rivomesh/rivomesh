package io.github.rivomesh.platform;

import io.github.rivomesh.cdc.TargetProduct;
import io.github.rivomesh.cdc.AnalyticalConnectionV1;

import io.github.rivomesh.api.JdbcWorkspaceProvider.SelectLimit;
import io.github.rivomesh.api.SqlTokens;
import io.github.rivomesh.api.SqlTokens.Token;
import java.util.List;
import java.util.Set;

/** Adds a row limit only to a single SELECT with a clear outer query boundary. */
final class WorkspaceSelectLimit {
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

    record Prepared(String sql, Integer automaticLimit) {}

    private WorkspaceSelectLimit() {}

    static Prepared prepare(String sql, String product, int limit) {
        var original = new Prepared(sql, null);
        var tokens = tokens(sql, product);
        if (tokens.isEmpty() || tokens.stream().anyMatch(token -> STATE_CHANGING_FUNCTIONS.contains(token.text()))) return original;
        var outer = tokens.stream().filter(token -> token.depth() == 0).toList();
        int size = outer.size();
        if (size == 0) return original;
        if (";".equals(outer.getLast().text())) size--;
        if (size < 2) return original;
        var statement = outer.subList(0, size);
        if (tokens.stream().filter(token -> ";".equals(token.text())).count() > outer.size() - size) return original;

        int select = 0;
        if ("WITH".equals(statement.getFirst().text())) {
            while (select < size && !"SELECT".equals(statement.get(select).text())) select++;
        }
        if (select >= size - 1 || !"SELECT".equals(statement.get(select).text())) return original;
        int start = statement.get(select).start();
        // Data-changing CTEs and scripts must run as supplied.
        if (tokens.stream().anyMatch(token -> token.start() < start && COMMANDS.contains(token.text()))) return original;
        var query = statement.subList(select + 1, size);
        var workspace = JdbcWorkspaces.find(product);
        SelectLimit nativeLimit = workspace == null ? null : workspace.selectLimit();
        boolean top = nativeLimit == SelectLimit.TOP;
        boolean prefix = top || nativeLimit == SelectLimit.FIRST;
        for (int i = 0; i < query.size(); i++) {
            String word = query.get(i).text();
            boolean call = i + 1 < query.size() && "(".equals(query.get(i + 1).text());
            if (ROW_CLAUSES.contains(word) || QUERY_SIDE_CLAUSES.contains(word) || COMMANDS.contains(word) && !call
                    || prefix && SET_OPERATIONS.contains(word) || top && "@".equals(word))
                return original;
        }

        String clause;
        int insertion;
        if (prefix) {
            Token next = query.getFirst();
            if (SELECT_MODIFIERS.contains(next.text()) && query.size() < 2) return original;
            if (nativeLimit == SelectLimit.FIRST && SELECT_MODIFIERS.contains(next.text())) return original;
            insertion = SELECT_MODIFIERS.contains(next.text()) ? next.end() : statement.get(select).end();
            clause = top ? " TOP (" + limit + ")" : " FIRST " + limit;
            if (!Character.isWhitespace(sql.charAt(insertion))) clause += " ";
        } else {
            insertion = statement.getLast().end();
            var syntax = io.github.rivomesh.cdc.CatalogSnapshots.workspaceSyntax(product);
            if (syntax != null && syntax.trailingResultFormat() != null) {
                for (int i = 1; i < query.size() - 1; i++) {
                    Token token = query.get(i);
                    if (("FORMAT".equals(token.text()) && syntax.trailingResultFormat().equals(query.get(i + 1).text()))
                            || (token.text().equals(syntax.settingsClause()) && i + 2 < query.size() && "=".equals(query.get(i + 2).text()))) {
                        insertion = query.get(i - 1).end();
                        break;
                    }
                }
                if (query.size() >= 2 && "FORMAT".equals(query.get(query.size() - 2).text())
                        && !syntax.trailingResultFormat().equals(query.getLast().text())) return original;
            }
            clause = nativeLimit == SelectLimit.FETCH_FIRST
                    ? " FETCH FIRST " + limit + " ROWS ONLY" : " LIMIT " + limit;
        }
        return new Prepared(sql.substring(0, insertion) + clause + sql.substring(insertion), limit);
    }

    record ScopedSelect(Prepared statement, String object) { }

    static Prepared nativeSnapshotSelect(String sql, int limit, String errorPrefix, java.util.function.Predicate<String> allowed) {
        return scopedSelect(sql, limit, errorPrefix, allowed).statement();
    }

    static ScopedSelect scopedSelect(String sql, int limit, String product, java.util.function.Predicate<String> allowed) {
        var parsed = tokens(sql, product);
        if (parsed.isEmpty() || !"SELECT".equals(parsed.getFirst().text())
                || parsed.stream().anyMatch(t -> COMMANDS.contains(t.text()) || QUERY_SIDE_CLAUSES.contains(t.text())
                        || SET_OPERATIONS.contains(t.text()) || STATE_CHANGING_FUNCTIONS.contains(t.text()))
                || parsed.stream().filter(t -> "SELECT".equals(t.text())).count() != 1
                || parsed.stream().filter(t -> "FROM".equals(t.text())).count() != 1)
            throw new IllegalArgumentException(product + "_WORKSPACE_SELECT_REQUIRED");
        var outer = parsed.stream().filter(token -> token.depth() == 0).toList();
        int from = 0;
        while (from < outer.size() && !"FROM".equals(outer.get(from).text())) from++;
        if (from + 1 >= outer.size()) throw new IllegalArgumentException(product + "_WORKSPACE_SELECT_REQUIRED");
        var table = outer.get(from + 1);
        String name = sql.substring(table.start(), table.end());
        if (table.text().isEmpty() && name.length() >= 2 && (name.charAt(0) == '"' || name.charAt(0) == '`'))
            name = name.substring(1, name.length() - 1);
        if (!allowed.test(name)
                || from + 2 < outer.size() && !Set.of("WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", ";").contains(outer.get(from + 2).text()))
            throw new IllegalArgumentException(product + "_WORKSPACE_INDEX_REQUIRED");
        int finalToken = ";".equals(outer.getLast().text()) ? outer.size() - 2 : outer.size() - 1;
        if (parsed.stream().filter(t -> ";".equals(t.text())).count() != (finalToken == outer.size() - 2 ? 1 : 0))
            throw new IllegalArgumentException(product + "_WORKSPACE_SELECT_REQUIRED");
        var limits = outer.stream().filter(t -> "LIMIT".equals(t.text())).toList();
        if (limits.isEmpty()) return new ScopedSelect(new Prepared(sql.substring(0, outer.get(finalToken).end()) + " LIMIT " + limit, limit), name);
        if (limits.size() != 1 || finalToken < 1 || !limits.getFirst().equals(outer.get(finalToken - 1))
                || !outer.get(finalToken).text().matches("[1-9][0-9]{0,8}"))
            throw new IllegalArgumentException(product + "_WORKSPACE_SELECT_REQUIRED");
        int requested = Integer.parseInt(outer.get(finalToken).text());
        if (requested > limit) return new ScopedSelect(new Prepared(sql.substring(0, outer.get(finalToken).start()) + limit, limit), name);
        return new ScopedSelect(new Prepared(sql.substring(0, outer.get(finalToken).end()), null), name);
    }

    private static List<Token> tokens(String sql, String product) {
        var catalog = io.github.rivomesh.cdc.CatalogSnapshots.connectionProfile(product);
        boolean hashComments = TargetProduct.hasCatalogWriter(product)
                || AnalyticalConnectionV1.uses(product, AnalyticalConnectionV1.Transport.JDBC)
                || catalog != null && catalog.relationMetadata()
                   && JdbcConnectionReviews.forCatalog(catalog.endpointPrefix()) != null;
        boolean pg = JdbcWorkspaces.pgProtocol(product) || JdbcWorkspaces.compatiblePg(product) || RelationalConnections.clusterCatalog(product);
        var workspace = JdbcWorkspaces.find(product);
        return SqlTokens.read(sql, hashComments, pg, workspace != null && workspace.selectLimit() == SelectLimit.TOP);
    }
}
