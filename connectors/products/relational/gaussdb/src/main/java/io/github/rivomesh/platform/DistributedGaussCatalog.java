package io.github.rivomesh.platform;

import io.github.rivomesh.api.AnalyticalCatalog;
import io.github.rivomesh.api.JdbcCatalogQuery;
import io.github.rivomesh.api.JdbcWorkspaceProvider.RelationDetail;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Read-only relation details for a connection already identified as a Huawei distributed coordinator. */
final class DistributedGaussCatalog {
    private static final String SELECT_TABLE = """
            FROM pg_catalog.pg_class t JOIN pg_catalog.pg_namespace s ON s.oid=t.relnamespace
            %s
            WHERE CAST(s.nspname AS text) COLLATE "C"=? AND CAST(t.relname AS text) COLLATE "C"=?
              AND t.relkind IN ('r','v','m','f','p')
              AND pg_catalog.has_schema_privilege(s.oid,'USAGE')
              AND pg_catalog.has_table_privilege(t.oid,'SELECT')
            """;
    private static final String INDEX_KINDS = "SELECT i.relname,i.relkind::text " + SELECT_TABLE.formatted("""
            JOIN pg_catalog.pg_index x ON x.indrelid=t.oid
            JOIN pg_catalog.pg_class i ON i.oid=x.indexrelid
            """) + " ORDER BY i.relname";
    private static final String DISTRIBUTION = "SELECT d.pclocatortype::text,d.pcattnum::text " + SELECT_TABLE.formatted(
            "JOIN pg_catalog.pgxc_class d ON d.pcrelid=t.oid");
    private static final Set<String> KEYED = Set.of("H", "G", "L", "M");
    private static final Set<String> KEYLESS = Set.of("R", "N");
    private static final Set<String> CATALOG_UNAVAILABLE = Set.of("42501", "42000", "42P01", "42703", "0A000");

    private DistributedGaussCatalog() {}

    static RelationDetail read(Connection connection, String catalog, String schema, String table,
                                           String kind, boolean postgresProjection) throws SQLException {
        var detail = OpenGaussCatalog.read(connection, catalog, schema, table, kind, postgresProjection, true);
        var base = detail.relation();
        var unavailable = new ArrayList<>(base.unavailable());
        var details = new LinkedHashMap<>(base.constraintsAndIndexes());
        Map<String, Object> attributes = Map.of();
        if (unavailable.contains("indexes") || kind.contains("VIEW") || kind.contains("FOREIGN")) {
            unavailable.add("distribution");
        } else {
            if (details.get("indexes") instanceof List<?> indexes && !indexes.isEmpty())
                details.put("indexes", classifiedIndexes(connection, schema, table, indexes));
            // The catalog is optional across releases and grants. The caller rolls back this read-only
            // transaction, so keep this query last if an old server rejects the dictionary reference.
            var distribution = distribution(connection, schema, table, base.columns());
            attributes = Map.of("distribution", distribution);
            if (!"OBSERVED".equals(distribution.get("state"))) unavailable.add("distribution");
        }
        return new RelationDetail(detail.nativeSchema(), detail.schema(),
                new AnalyticalCatalog.Relation(base.catalog(), base.table(), base.type(), base.comment(),
                        base.viewDefinition(), base.columns(), Map.copyOf(details), List.copyOf(unavailable),
                        base.textTruncated()), attributes);
    }

    private static List<Map<String, Object>> classifiedIndexes(Connection connection, String schema, String table,
                                                               List<?> indexes) throws SQLException {
        var kinds = new HashMap<String, String>();
        try (var query = JdbcCatalogQuery.query(connection, INDEX_KINDS, schema, table); var rows = query.executeQuery()) {
            int count = 0;
            while (rows.next()) {
                if (++count > AnalyticalCatalog.ROW_LIMIT) throw new IllegalArgumentException("STRUCTURE_DETAIL_LIMIT");
                kinds.put(rows.getString(1), switch (rows.getString(2)) {
                    case "i" -> "ORDINARY";
                    case "G" -> "GLOBAL_SECONDARY";
                    case "I" -> "PARTITION_INDEX";
                    default -> "UNCONFIRMED";
                });
            }
        }
        var results = new ArrayList<Map<String, Object>>(indexes.size());
        for (var item : indexes) {
            if (!(item instanceof Map<?, ?> index)) continue;
            var result = new LinkedHashMap<String, Object>();
            index.forEach((key, value) -> result.put((String) key, value));
            result.put("kind", kinds.getOrDefault(result.get("name"), "UNCONFIRMED"));
            results.add(Map.copyOf(result));
        }
        return List.copyOf(results);
    }

    private static Map<String, Object> distribution(Connection connection, String schema, String table,
                                                    List<AnalyticalCatalog.Column> columns) throws SQLException {
        try (var query = JdbcCatalogQuery.query(connection, DISTRIBUTION, schema, table); var rows = query.executeQuery()) {
            if (!rows.next()) return placement("DISTRIBUTION_RULE_UNCONFIRMED", null, List.of());
            String locator = rows.getString(1), vector = rows.getString(2);
            if (rows.next()) return placement("DISTRIBUTION_RULE_UNCONFIRMED", null, List.of());
            if (locator != null && KEYED.contains(locator)) {
                var keys = distributionColumns(vector, columns);
                return keys.isEmpty() ? placement("DISTRIBUTION_RULE_UNCONFIRMED", locator, keys)
                        : placement("OBSERVED", locator, keys);
            }
            if (locator != null && KEYLESS.contains(locator) && (vector == null || vector.isBlank()))
                return placement("OBSERVED", locator, List.of());
            return placement("DISTRIBUTION_RULE_UNCONFIRMED", locator, List.of());
        } catch (SQLException failure) {
            String state = failure.getSQLState();
            if (state != null && CATALOG_UNAVAILABLE.contains(state))
                return placement("CATALOG_UNAVAILABLE", null, List.of());
            throw failure;
        }
    }

    private static List<String> distributionColumns(String vector, List<AnalyticalCatalog.Column> columns) {
        if (vector == null || vector.isBlank()) return List.of();
        var names = new HashMap<Integer, String>();
        columns.forEach(column -> names.put(column.position(), column.name()));
        String[] positions = vector.strip().split("\\s+");
        if (positions.length > names.size()) return List.of();
        var seen = new HashSet<Integer>();
        var ordered = new ArrayList<String>(positions.length);
        for (String position : positions) {
            try {
                int number = Integer.parseInt(position);
                String name = names.get(number);
                if (name == null || !seen.add(number)) return List.of();
                ordered.add(name);
            } catch (NumberFormatException malformed) {
                return List.of();
            }
        }
        return List.copyOf(ordered);
    }

    private static Map<String, Object> placement(String state, String locator, List<String> columns) {
        return locator == null ? Map.of("state", state, "columns", columns)
                : Map.of("state", state, "locator", locator, "columns", columns);
    }
}
