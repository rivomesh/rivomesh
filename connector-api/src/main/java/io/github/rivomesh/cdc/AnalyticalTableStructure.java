package io.github.rivomesh.cdc;

import java.sql.PreparedStatement;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Shared table-description format and limits for task-level metadata. */
public final class AnalyticalTableStructure {
    public static final int DETAILS = 256;

    private AnalyticalTableStructure() {}

    public static String tableQuery(String after, int limit) {
        return tableQuery(after, limit, "");
    }

    public static String tableQuery(String after, int limit, String visibility) {
        return "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA=?"
                + (after == null ? "" : " AND TABLE_NAME>?") + visibility + " ORDER BY TABLE_NAME LIMIT " + limit;
    }

    public static String columnQuery() {
        return "SELECT COLUMN_NAME,DATA_TYPE,IS_NULLABLE,ORDINAL_POSITION FROM information_schema.COLUMNS"
                + " WHERE TABLE_SCHEMA=? AND TABLE_NAME=? ORDER BY ORDINAL_POSITION LIMIT " + (DETAILS + 1);
    }

    public static String[] parameters(String namespace, String after) {
        return after == null ? new String[]{namespace} : new String[]{namespace, after};
    }

    public static void bind(PreparedStatement query, String... parameters) throws Exception {
        query.setQueryTimeout(5);
        for (int i = 0; i < parameters.length; i++) query.setString(i+1, parameters[i]);
    }

    public static Map<String,Object> result(String table, String type, List<Map<String,Object>> columns,
                                            List<Map<String,Object>> keys, List<Map<String,Object>> indexes, List<String> unavailable) {
        return Map.of("name", table, "type", type, "columns", columns, "primaryKeys", keys, "foreignKeys", List.of(),
                "constraints", List.of(), "indexes", indexes, "unavailable", unavailable);
    }

    public static Map<String,Object> properties(Object... fields) {
        Map<String,Object> result = new LinkedHashMap<>();
        for (int i = 0; i < fields.length; i+=2) {
            if (fields[i+1] != null) result.put((String) fields[i], fields[i+1]);
        }
        return result;
    }

    public static void add(List<Map<String,Object>> items, Map<String,Object> value) {
        if (items.size() == DETAILS) throw new IllegalArgumentException("STRUCTURE_DETAIL_LIMIT");
        items.add(value);
    }
}
