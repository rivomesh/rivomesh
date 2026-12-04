package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static io.github.rivomesh.cdc.ClickHouseMaterializer.literal;
import static io.github.rivomesh.cdc.AnalyticalTableStructure.*;

public final class ClickHouseTableStructure {
    private ClickHouseTableStructure() {}

    public static List<String> tables(ClickHouseHttpClient.Settings settings, String namespace, String after, int limit) throws Exception {
        try (var client = new ClickHouseHttpClient(settings)) {
            var rows = clickhouse(client, "SELECT name FROM system.tables WHERE database=" + literal(namespace)
                    + (after == null ? "" : " AND name>" + literal(after))
                    + " ORDER BY name LIMIT " + limit);
            List<String> names = new ArrayList<>();
            for (var row : rows) names.add(row.get(0).asText());
            return names;
        }
    }

    public static Map<String,Object> describe(ClickHouseHttpClient.Settings settings, String namespace, String table) throws Exception {
        try (var client = new ClickHouseHttpClient(settings)) {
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
}
