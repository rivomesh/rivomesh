package io.github.rivomesh.cdc;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.NativeSnapshotProvider.Login;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

import static io.github.rivomesh.cdc.AnalyticalTableStructure.*;

/** Live catalog reads through the same analytical clients used by materializers. */
public final class AnalyticalStructure {
    private static Login login(PipelineConfig.Target target) {
        return NativeSnapshots.login(target.url, target.username, target.password);
    }

    private AnalyticalStructure() {}

    public static List<String> tables(PipelineConfig.Target target, String namespace, String after, int limit) throws Exception {
        return switch (target.product) {
            case CLICKHOUSE -> ClickHouseTableStructure.tables(PipelineConfig.clickHouseHttp(target), namespace, after, limit);
            case DORIS -> DorisTableStructure.tables(doris(target), namespace, after, limit);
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
            case STARROCKS -> StarRocksTableStructure.tables(login(target), target.id != null, namespace, after, limit);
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
            case CLICKHOUSE -> ClickHouseTableStructure.describe(PipelineConfig.clickHouseHttp(target), namespace, table);
            case STARROCKS -> StarRocksTableStructure.describe(login(target), namespace, table);
            case DORIS -> DorisTableStructure.describe(doris(target), namespace, table);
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

    private static DorisSqlClient doris(PipelineConfig.Target target) {
        return new DorisSqlClient(target.url, target.username, target.password, Math.min(5000, target.doris.requestTimeoutMillis));
    }

    private static HiveSqlClient hive(PipelineConfig.Target target) {
        return new HiveSqlClient(target.url, target.username, target.password, Math.min(10, target.hive.queryTimeoutSeconds),
                target.hive.maximumSqlBytes, target.hive.maximumResponseBytes);
    }

}
