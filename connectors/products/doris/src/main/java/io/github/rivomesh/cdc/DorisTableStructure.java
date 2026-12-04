package io.github.rivomesh.cdc;

import io.github.rivomesh.SyncFailure;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static io.github.rivomesh.cdc.AnalyticalTableStructure.*;

public final class DorisTableStructure {
    private DorisTableStructure() {}

    public static List<String> tables(DorisSqlClient client, String namespace, String after, int limit) throws Exception {
        try (client) {
            return client.query(tableQuery(after, limit), parameters(namespace, after)).stream()
                    .map(row -> row.get("TABLE_NAME")).toList();
        }
    }

    public static Map<String,Object> describe(DorisSqlClient client, String namespace, String table) throws Exception {
        try (client) {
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
                } catch (SyncFailure failure) {
                    if (failure.retryable) throw failure;
                    unavailable.add("indexes");
                }
            }
            return result(table, type, columns, List.of(), indexes, unavailable);
        }
    }
}
