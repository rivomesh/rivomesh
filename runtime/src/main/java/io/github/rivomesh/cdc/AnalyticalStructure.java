package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import java.sql.PreparedStatement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

import static io.github.rivomesh.cdc.ClickHouseMaterializer.literal;

/** Live catalog reads through the same analytical clients used by materializers. */
public final class AnalyticalStructure {
    private static java.sql.Connection starRocks(PipelineConfig.Target target) throws Exception {
        var connection = JdbcConnections.open(PipelineConfig.driver(target.product), target.url, target.username,
                target.password, Map.of("connectTimeout", "5000", "socketTimeout", "12000", "enableQueryTimeouts", "false"));
        try {
            AnalyticalJdbcProfile.verify(connection, TargetProduct.STARROCKS);
            return connection;
        } catch (Exception failure) {
            try { connection.close(); } catch (Exception close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    private static final int DETAILS = 256;

    private AnalyticalStructure() {}

    public static List<String> tables(PipelineConfig.Target target, String namespace, String after, int limit) throws Exception {
        return switch (target.product) {
            case CLICKHOUSE -> {
                try (var client = new ClickHouseHttpClient(PipelineConfig.clickHouseHttp(target))) {
                    var rows = clickhouse(client, "SELECT name FROM system.tables WHERE database=" + literal(namespace)
                            + (after == null ? "" : " AND name>" + literal(after))
                            + " ORDER BY name LIMIT " + limit);
                    List<String> names = new ArrayList<>();
                    for (var row : rows) names.add(row.get(0).asText());
                    yield names;
                }
            }
            case DORIS -> {
                try (var client = doris(target)) {
                    yield client.query(tableQuery(after, limit), parameters(namespace, after)).stream()
                            .map(row -> row.get("TABLE_NAME")).toList();
                }
            }
            case HIVE -> {
                try (var client = hive(target)) {
                    TreeSet<String> page = new TreeSet<>();
                    for (var row : client.query("SHOW TABLES IN " + HiveRows.q(namespace))) {
                        String name = row.get("tab_name");
                        if (name == null && row.size() == 1) name = row.values().iterator().next();
                        if (name == null) throw new IllegalStateException("STRUCTURE_CATALOG_INVALID");
                        if (after == null || name.compareTo(after) > 0) page.add(name);
                        if (page.size() > limit) page.pollLast();
                    }
                    yield List.copyOf(page);
                }
            }
            case STARROCKS -> {
                try (var connection = starRocks(target); var query = connection.prepareStatement(
                        tableQuery(after, limit, target.id == null ? "" : " AND LEFT(TABLE_NAME, 4) <> '_rm_'"))) {
                    bind(query, parameters(namespace, after));
                    List<String> tables = new ArrayList<>();
                    try (var rows = query.executeQuery()) {
                        while (rows.next()) tables.add(rows.getString(1));
                    }
                    yield tables;
                }
            }
            case GBASE_8A -> {
                try (var connection = JdbcConnections.open(Gbase8aMaterializer.DRIVER, target.url, target.username, target.password);
                     var query = connection.prepareStatement(tableQuery(after, limit))) {
                    bind(query, parameters(namespace, after));
                    List<String> tables = new ArrayList<>();
                    try (var rows = query.executeQuery()) {
                        while (rows.next()) tables.add(rows.getString(1));
                    }
                    yield tables;
                }
            }
            default -> throw new IllegalArgumentException("STRUCTURE_PROFILE_UNSUPPORTED");
        };
    }

    public static Map<String,Object> describe(PipelineConfig.Target target, String namespace, String table) throws Exception {
        return switch (target.product) {
            case CLICKHOUSE -> describeClickHouse(target, namespace, table);
            case STARROCKS -> {
                try (var connection = starRocks(target)) {
                    String type;
                    try (var query = connection.prepareStatement(
                            "SELECT TABLE_TYPE FROM information_schema.tables WHERE TABLE_SCHEMA=? AND TABLE_NAME=?")) {
                        bind(query, new String[]{namespace, table});
                        try (var rows = query.executeQuery()) {
                            if (!rows.next()) throw new IllegalArgumentException("STRUCTURE_TABLE_NOT_VISIBLE");
                            type = rows.getString(1);
                        }
                    }
                    List<Map<String, Object>> columns = new ArrayList<>();
                    try (var query = connection.prepareStatement(columnQuery())) {
                        bind(query, new String[]{namespace, table});
                        try (var rows = query.executeQuery()) {
                            while (rows.next()) add(columns, properties("name", rows.getString("COLUMN_NAME"),
                                    "type", rows.getString("DATA_TYPE"), "nullable", rows.getString("IS_NULLABLE"),
                                    "position", rows.getString("ORDINAL_POSITION")));
                        }
                    }
                    yield result(table, type, columns, List.of(), List.of(),
                            List.of("primaryKeys", "indexes", "foreignKeys", "constraints"));
                }
            }
            case DORIS -> {
                try (var client = doris(target)) {
                    var objects = client.query("SELECT TABLE_TYPE FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?",
                            namespace, table);
                    if (objects.size() != 1) throw new IllegalArgumentException("STRUCTURE_TABLE_NOT_VISIBLE");
                    List<Map<String,Object>> columns = new ArrayList<>();
                    for (var row : client.query(columnQuery(), namespace, table)) {
                        add(columns, properties("name", row.get("COLUMN_NAME"), "type", row.get("DATA_TYPE"),
                                "nullable", row.get("IS_NULLABLE"), "position", row.get("ORDINAL_POSITION")));
                    }
                    String type = objects.getFirst().get("TABLE_TYPE");
                    List<Map<String,Object>> indexes = new ArrayList<>();
                    List<String> unavailable = new ArrayList<>(List.of("primaryKeys", "foreignKeys", "constraints"));
                    if ("BASE TABLE".equalsIgnoreCase(type)) {
                        try {
                            for (var row : client.query("SHOW INDEX FROM " + DorisRows.q(namespace) + "." + DorisRows.q(table))) {
                                String uniqueness = row.get("Non_unique");
                                add(indexes, properties("name", row.get("Key_name"), "column", row.get("Column_name"),
                                        "position", row.get("Seq_in_index"), "type", row.get("Index_type"),
                                        "unique", switch (uniqueness == null ? "" : uniqueness) {
                                            case "0" -> true;
                                            case "1" -> false;
                                            default -> null;
                                        }));
                            }
                        } catch (io.github.rivomesh.SyncFailure failure) {
                            if (failure.retryable) throw failure;
                            unavailable.add("indexes");
                        }
                    }
                    yield result(table, type, columns, List.of(), indexes, unavailable);
                }
            }
            case HIVE -> {
                try (var client = hive(target)) {
                    List<Map<String,Object>> columns = new ArrayList<>();
                    for (var row : client.query("DESCRIBE " + HiveRows.q(namespace) + "." + HiveRows.q(table))) {
                        String name = row.get("col_name"), type = row.get("data_type");
                        if (name != null && !name.isBlank() && !name.startsWith("#") && type != null && !type.isBlank()) {
                            if (columns.stream().noneMatch(column -> column.get("name").equals(name)))
                                add(columns, properties("name", name, "type", type, "position", columns.size() + 1));
                        }
                    }
                    if (columns.isEmpty()) throw new IllegalArgumentException("STRUCTURE_TABLE_NOT_VISIBLE");
                    yield result(table, "TABLE OR VIEW", columns, List.of(), List.of(),
                            List.of("primaryKeys", "foreignKeys", "constraints", "indexes"));
                }
            }
            case GBASE_8A -> {
                try (var connection = JdbcConnections.open(Gbase8aMaterializer.DRIVER, target.url, target.username, target.password);
                     var query = connection.prepareStatement(columnQuery())) {
                    bind(query, namespace, table);
                    List<Map<String,Object>> columns = new ArrayList<>();
                    try (var rows = query.executeQuery()) {
                        while (rows.next()) add(columns, properties("name", rows.getString(1), "type", rows.getString(2),
                                "nullable", rows.getString(3), "position", rows.getString(4)));
                    }
                    if (columns.isEmpty()) throw new IllegalArgumentException("STRUCTURE_TABLE_NOT_VISIBLE");
                    yield result(table, "TABLE OR VIEW", columns, List.of(), List.of(),
                            List.of("primaryKeys", "foreignKeys", "constraints", "indexes"));
                }
            }
            default -> throw new IllegalArgumentException("STRUCTURE_PROFILE_UNSUPPORTED");
        };
    }

    private static Map<String,Object> describeClickHouse(PipelineConfig.Target target, String namespace, String table) throws Exception {
        try (var client = new ClickHouseHttpClient(PipelineConfig.clickHouseHttp(target))) {
            String database = "database=" + literal(namespace);
            String qualifiedTable = database + " AND table=" + literal(table);
            var objects = clickhouse(client, "SELECT engine FROM system.tables WHERE " + database + " AND name=" + literal(table));
            if (objects.size() != 1) throw new IllegalArgumentException("STRUCTURE_TABLE_NOT_VISIBLE");
            List<Map<String,Object>> columns = new ArrayList<>(), keys = new ArrayList<>(), indexes = new ArrayList<>();
            for (var row : clickhouse(client, "SELECT name,type,position,default_kind,is_in_primary_key FROM system.columns WHERE "
                    + qualifiedTable + " ORDER BY position LIMIT " + (DETAILS + 1))) {
                add(columns, properties("name", row.get(0).asText(), "type", row.get(1).asText(),
                        "position", row.get(2).asText(), "generated", row.get(3).asText()));
                if (row.get(4).asInt() != 0) keys.add(properties("column", row.get(0).asText()));
            }
            for (var row : clickhouse(client, "SELECT name,expr,type FROM system.data_skipping_indices WHERE "
                    + qualifiedTable + " ORDER BY name LIMIT " + (DETAILS + 1))) {
                add(indexes, properties("name", row.get(0).asText(), "column", row.get(1).asText(), "type", row.get(2).asText()));
            }
            return result(table, objects.get(0).get(0).asText(), columns, keys, indexes, List.of("foreignKeys", "constraints"));
        }
    }

    private static JsonNode clickhouse(ClickHouseHttpClient client, String sql) throws Exception {
        return client.query(sql).path("data");
    }

    private static DorisSqlClient doris(PipelineConfig.Target target) {
        return new DorisSqlClient(target.url, target.username, target.password, Math.min(5000, target.doris.requestTimeoutMillis));
    }

    private static HiveSqlClient hive(PipelineConfig.Target target) {
        return new HiveSqlClient(target.url, target.username, target.password, Math.min(10, target.hive.queryTimeoutSeconds),
                target.hive.maximumSqlBytes, target.hive.maximumResponseBytes);
    }

    private static String tableQuery(String after, int limit) {
        return tableQuery(after, limit, "");
    }

    private static String tableQuery(String after, int limit, String visibility) {
        return "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA=?"
                + (after == null ? "" : " AND TABLE_NAME>?") + visibility + " ORDER BY TABLE_NAME LIMIT " + limit;
    }

    private static String columnQuery() {
        return "SELECT COLUMN_NAME,DATA_TYPE,IS_NULLABLE,ORDINAL_POSITION FROM information_schema.COLUMNS"
                + " WHERE TABLE_SCHEMA=? AND TABLE_NAME=? ORDER BY ORDINAL_POSITION LIMIT " + (DETAILS + 1);
    }

    private static String[] parameters(String namespace, String after) {
        return after == null ? new String[]{namespace} : new String[]{namespace, after};
    }

    private static void bind(PreparedStatement query, String... parameters) throws Exception {
        query.setQueryTimeout(5);
        for (int i = 0; i < parameters.length; i++) query.setString(i+1, parameters[i]);
    }

    private static Map<String,Object> result(String table, String type, List<Map<String,Object>> columns,
                                            List<Map<String,Object>> keys, List<Map<String,Object>> indexes, List<String> unavailable) {
        return Map.of("name", table, "type", type, "columns", columns, "primaryKeys", keys, "foreignKeys", List.of(),
                "constraints", List.of(), "indexes", indexes, "unavailable", unavailable);
    }

    private static Map<String,Object> properties(Object... fields) {
        Map<String,Object> result = new LinkedHashMap<>();
        for (int i = 0; i < fields.length; i+=2) {
            if (fields[i+1] != null) result.put((String) fields[i], fields[i+1]);
        }
        return result;
    }

    private static void add(List<Map<String,Object>> items, Map<String,Object> value) {
        if (items.size() == DETAILS) throw new IllegalArgumentException("STRUCTURE_DETAIL_LIMIT");
        items.add(value);
    }
}
