package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.AnalyticalCatalog;
import io.github.rivomesh.api.AnalyticalTargetProvider.Login;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Reads privilege-filtered ClickHouse system tables without sampling business rows. */
public final class ClickHouseCatalog {
    private static final String INTERNAL = "('system','information_schema','INFORMATION_SCHEMA')";

    private ClickHouseCatalog() {}

    public static List<AnalyticalCatalog.Item> browse(Login login, AnalyticalCatalog.Kind kind,
                                                String catalog, String table, String after, int limit) throws Exception {
        String sql = switch (kind) {
            case CATALOG -> "SELECT name,engine FROM system.databases WHERE name NOT IN " + INTERNAL
                    + afterName(after) + " ORDER BY name";
            case TABLE -> "SELECT name,engine FROM system.tables WHERE is_temporary=0 AND database="
                    + literal(catalog) + afterName(after) + " ORDER BY name";
            case COLUMN -> "SELECT name,type,position FROM system.columns WHERE database=" + literal(catalog)
                    + " AND table=" + literal(table) + (after == null ? "" : " AND position > " + position(after))
                    + " ORDER BY position";
            default -> throw invalid();
        };
        try (var client = connect(login)) {
            requireVisibleScope(client, kind, catalog, table);
            var result = new ArrayList<AnalyticalCatalog.Item>();
            for (JsonNode row : client.query(sql + " LIMIT " + limit).path("data"))
                result.add(new AnalyticalCatalog.Item(row.get(0).textValue(), row.get(1).textValue(),
                        kind == AnalyticalCatalog.Kind.COLUMN ? parsePosition(row.get(2)) : null));
            return List.copyOf(result);
        } catch (SyncFailure failure) {
            throw failure(failure);
        }
    }

    public static AnalyticalCatalog.Relation describe(Login login, String catalog, String table,
                                                boolean postgresProjection) throws Exception {
        if (Set.of("system", "information_schema", "INFORMATION_SCHEMA").contains(catalog))
            throw new IllegalArgumentException("CONNECTION_EXPLORER_TABLE_NOT_VISIBLE");
        String filter = "database=" + literal(catalog) + " AND ";
        try (var client = connect(login)) {
            var tables = client.query("SELECT engine,comment,as_select,primary_key,sorting_key,partition_key "
                    + "FROM system.tables WHERE is_temporary=0 AND " + filter + "name=" + literal(table)
                    + " LIMIT 1").path("data");
            if (tables.isEmpty()) throw new IllegalArgumentException("CONNECTION_EXPLORER_TABLE_NOT_VISIBLE");
            JsonNode tableRow = tables.get(0);
            var bounded = new AnalyticalCatalog.TextLimit();
            String engine = tableRow.get(0).textValue(), comment = bounded.read(tableRow.get(1).textValue());
            String view = engine.contains("View") ? bounded.read(tableRow.get(2).textValue()) : null;
            var columns = new ArrayList<AnalyticalCatalog.Column>();
            var primary = new ArrayList<Map<String, Object>>();
            for (JsonNode row : client.query("SELECT name,type,position,comment,default_kind,default_expression,"
                    + "is_in_primary_key FROM system.columns WHERE " + filter + "table=" + literal(table)
                    + " ORDER BY position LIMIT " + (AnalyticalCatalog.ROW_LIMIT + 1)).path("data")) {
                if (columns.size() == AnalyticalCatalog.ROW_LIMIT) throw tooLarge();
                String name = row.get(0).textValue(), type = row.get(1).textValue(), attributes = row.get(4).textValue();
                String expression = bounded.read(row.get(5).textValue());
                int ordinal = parsePosition(row.get(2));
                if (row.get(6).asInt() == 1)
                    primary.add(Map.of("name", "PRIMARY KEY", "column", name, "position", ordinal));
                boolean derived = Set.of("MATERIALIZED", "ALIAS").contains(attributes);
                columns.add(new AnalyticalCatalog.Column(name, bounded.read(type), ordinal,
                        type.startsWith("Nullable(") || type.startsWith("LowCardinality(Nullable("),
                        bounded.read(row.get(3).textValue()), "DEFAULT".equals(attributes) ? expression : null,
                        derived ? expression : null, attributes, postgresProjection
                        ? project(type) : null));
            }
            var indexes = new ArrayList<Map<String, Object>>();
            var unavailable = new ArrayList<>(List.of("constraints"));
            try {
                for (JsonNode row : client.query("SELECT name,type,expr FROM system.data_skipping_indices WHERE "
                        + filter + "table=" + literal(table) + " ORDER BY name LIMIT " + (AnalyticalCatalog.ROW_LIMIT + 1)).path("data")) {
                    if (indexes.size() == AnalyticalCatalog.ROW_LIMIT) throw tooLarge();
                    indexes.add(Map.of("name", row.get(0).textValue(), "type", row.get(1).textValue(),
                            "column", bounded.read(row.get(2).textValue()), "unique", false));
                }
            } catch (SyncFailure failure) {
                if (!Set.of("CLICKHOUSE_SERVER_497", "CLICKHOUSE_HTTP_403").contains(failure.code)) throw failure;
                unavailable.add("indexes");
            }
            if (view != null && view.isEmpty()) unavailable.add("viewDefinition");
            var constraints = Map.<String, Object>of("primaryKeys", primary, "indexes", indexes,
                    "storage", Map.of("engine", engine, "primaryKeyExpression", bounded.read(tableRow.get(3).textValue()),
                            "sortingKey", bounded.read(tableRow.get(4).textValue()),
                            "partitionKey", bounded.read(tableRow.get(5).textValue())));
            return new AnalyticalCatalog.Relation(catalog, table, engine, comment, view, List.copyOf(columns),
                    constraints, List.copyOf(unavailable), bounded.truncated());
        } catch (SyncFailure failure) {
            throw failure(failure);
        }
    }

    public static ClickHouseHttpClient connect(Login login) throws Exception {
        var settings = new ClickHouseHttpClient.Settings();
        settings.url = login.endpoint();
        settings.username = login.username().isBlank() ? "default" : login.username();
        settings.password = login.credential() == null ? "" : login.credential();
        settings.connectTimeoutMillis = 2500;
        settings.requestTimeoutMillis = 4000;
        settings.maximumResponseBytes = 120 * 1024;
        return new ClickHouseHttpClient(settings);
    }

    private static void requireVisibleScope(ClickHouseHttpClient client, AnalyticalCatalog.Kind kind,
                                             String catalog, String table) throws Exception {
        if (kind == AnalyticalCatalog.Kind.CATALOG) return;
        if (Set.of("system", "information_schema", "INFORMATION_SCHEMA").contains(catalog))
            throw new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_SCOPE_NOT_VISIBLE");
        if (kind == AnalyticalCatalog.Kind.TABLE) {
            if (client.query("SELECT name FROM system.databases WHERE name=" + literal(catalog) + " LIMIT 1")
                    .path("data").isEmpty()) throw new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_SCOPE_NOT_VISIBLE");
        } else if (client.query("SELECT name FROM system.tables WHERE is_temporary=0 AND database="
                + literal(catalog) + " AND name=" + literal(table) + " LIMIT 1").path("data").isEmpty()) {
            throw new IllegalArgumentException("CONNECTION_EXPLORER_TABLE_NOT_VISIBLE");
        }
    }

    private static String afterName(String after) { return after == null ? "" : " AND name > " + literal(after); }
    private static String literal(String value) {
        return "unhex('" + HexFormat.of().formatHex(value.getBytes(StandardCharsets.UTF_8)) + "')";
    }

    private static int position(String value) {
        try {
            int parsed = Integer.parseInt(value);
            if (parsed > 0 && value.equals(Integer.toString(parsed))) return parsed;
        } catch (NumberFormatException invalid) {
            // The cursor will be refused using the same stable code as other selections.
        }
        throw invalid();
    }

    private static int parsePosition(JsonNode value) { return position(value.asText()); }

    private static AnalyticalCatalog.Projection project(String nativeType) {
        String type = nativeType.replaceFirst("^LowCardinality\\((.*)\\)$", "$1")
                .replaceFirst("^Nullable\\((.*)\\)$", "$1");
        String target = switch (type) {
            case "Int8", "Int16", "UInt8" -> "smallint";
            case "Int32", "UInt16" -> "integer";
            case "Int64", "UInt32" -> "bigint";
            case "UInt64" -> "numeric(20,0)";
            case "Bool" -> "boolean";
            case "Float32" -> "real";
            case "Float64" -> "double precision";
            case "Date", "Date32" -> "date";
            case "UUID" -> "uuid";
            default -> type.startsWith("Decimal(") ? type.replaceFirst("^Decimal", "numeric") : null;
        };
        if (target != null) return new AnalyticalCatalog.Projection(target, "MAPPED", null);
        if (type.equals("String") || type.startsWith("FixedString("))
            return new AnalyticalCatalog.Projection("bytea", "REVIEW_REQUIRED", "CHECK_NATIVE_BINARY_SEMANTICS");
        if (type.startsWith("DateTime"))
            return new AnalyticalCatalog.Projection("timestamptz", "REVIEW_REQUIRED", "CHECK_SOURCE_TIME_ZONE");
        return new AnalyticalCatalog.Projection(null, "UNMAPPED", "NO_SAFE_NATIVE_MAPPING");
    }

    private static AnalyticalCatalog.Conflict failure(SyncFailure failure) {
        return switch (failure.code) {
            case "CLICKHOUSE_SERVER_516", "CLICKHOUSE_HTTP_401" -> new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_AUTHENTICATION_REJECTED");
            case "CLICKHOUSE_SERVER_497", "CLICKHOUSE_HTTP_403" -> new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_PERMISSION_DENIED");
            case "CLICKHOUSE_RESPONSE_LIMIT" -> tooLarge();
            case "CLICKHOUSE_CONNECTION_RETRY" -> new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_UNREACHABLE");
            default -> new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_QUERY_FAILED");
        };
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("CONNECTION_EXPLORER_SELECTION_INVALID");
    }

    private static AnalyticalCatalog.Conflict tooLarge() {
        return new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_RESPONSE_TOO_LARGE");
    }
}
