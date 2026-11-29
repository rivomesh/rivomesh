package io.github.rivomesh.platform;

import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.cdc.DorisSqlClient;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** Doris internal-catalog reads through the same bounded Connector/J profile as the analytical sink. */
final class DorisCatalog {
    private static final String TABLE_FILTER = " TABLE_CATALOG='internal' AND TABLE_SCHEMA=?";
    private static final String SELECTED_TABLE = TABLE_FILTER + " AND TABLE_NAME=?";
    private static final String SYSTEM_DATABASES = "('information_schema','mysql','__internal_schema')";

    private DorisCatalog() {}

    static ConnectionExplorer.Kind kind(ConnectionExplorer.BrowseSelection selection) {
        selection.validate();
        if (selection.schema() != null || selection.table() != null && selection.catalog() == null)
            throw invalid();
        if (selection.table() != null && selection.format() == null) afterPosition(selection.after());
        return selection.catalog() == null ? ConnectionExplorer.Kind.CATALOG :
                selection.table() == null ? ConnectionExplorer.Kind.TABLE : ConnectionExplorer.Kind.COLUMN;
    }

    static List<ConnectionExplorer.Item> browse(ConnectionRegistry.Definition definition, ConnectionExplorer.Kind kind,
                                               String database, String table, String after, int limit) throws Exception {
        try (var client = open(definition)) {
            String cursor = after == null ? "" : after;
            String orderLimit = " LIMIT " + limit;
            return switch (kind) {
                case CATALOG -> query(client, "SELECT SCHEMA_NAME AS item_name FROM internal.information_schema.schemata"
                                + " WHERE CATALOG_NAME='internal' AND SCHEMA_NAME NOT IN " + SYSTEM_DATABASES
                                + " AND SCHEMA_NAME>? ORDER BY SCHEMA_NAME" + orderLimit, cursor)
                        .stream().map(row -> new ConnectionExplorer.Item(row.get("item_name"), null, null)).toList();
                case TABLE -> query(client, "SELECT TABLE_NAME AS item_name,TABLE_TYPE AS item_type"
                                + " FROM internal.information_schema.tables WHERE" + TABLE_FILTER
                                + " AND TABLE_SCHEMA NOT IN " + SYSTEM_DATABASES
                                + " AND TABLE_NAME>? ORDER BY TABLE_NAME" + orderLimit, database, cursor)
                        .stream().map(row -> new ConnectionExplorer.Item(row.get("item_name"), row.get("item_type"), null)).toList();
                case COLUMN -> {
                    table(client, database, table);
                    yield query(client, "SELECT COLUMN_NAME AS item_name, DATA_TYPE AS item_type, ORDINAL_POSITION AS item_position"
                                    + " FROM internal.information_schema.columns WHERE" + SELECTED_TABLE
                                    + " AND ORDINAL_POSITION>" + afterPosition(after) + " ORDER BY ORDINAL_POSITION" + orderLimit,
                                    database, table)
                            .stream().map(row -> new ConnectionExplorer.Item(row.get("item_name"), row.get("item_type"),
                                    Integer.parseInt(row.get("item_position")))).toList();
                }
                default -> throw invalid();
            };
        }
    }

    static ConnectionCatalog.Relation describe(ConnectionRegistry.Definition definition, String database, String name,
                                                ConnectionCatalog.Format format) throws Exception {
        try (var client = open(definition)) {
            var entry = table(client, database, name);
            String kind = entry.get("TABLE_TYPE");
            var text = new ConnectionCatalog.TextLimit();
            var unavailable = new ArrayList<String>();
            List<ConnectionCatalog.Column> columns = new ArrayList<>();
            List<Map<String, Object>> keys = new ArrayList<>();
            String object = "internal." + quote(database) + "." + quote(name);
            var dictionary = query(client, "SELECT COLUMN_NAME,ORDINAL_POSITION,COLUMN_KEY FROM internal.information_schema.columns"
                    + " WHERE" + SELECTED_TABLE + " ORDER BY ORDINAL_POSITION LIMIT " + (ConnectionCatalog.ROW_LIMIT + 1),
                    database, name);
            ensureBound(dictionary);
            var nativeColumns = query(client, "SHOW FULL COLUMNS FROM " + object);
            ensureBound(nativeColumns);
            Map<String, Map<String, String>> full = new HashMap<>();
            for (var row : nativeColumns) full.put(row.get("Field"), row);
            for (var row : dictionary) {
                String column = row.get("COLUMN_NAME");
                var nativeColumn = full.get(column);
                if (nativeColumn == null) throw new TaskService.Conflict("CONNECTION_CATALOG_RELATION_CHANGED");
                String type = nativeColumn.get("Type");
                int position = Integer.parseInt(row.get("ORDINAL_POSITION"));
                String model = keyModel(row.get("COLUMN_KEY"));
                if (model != null) keys.add(Map.of("column", column, "position", position, "model", model));
                String extra = nonempty(nativeColumn.get("Extra"));
                String attributes = model == null ? extra : extra == null ? model : model + " · " + extra;
                columns.add(new ConnectionCatalog.Column(column, text.read(type), position, "YES".equals(nativeColumn.get("Null")),
                        text.read(nonempty(nativeColumn.get("Comment"))), text.read(nativeColumn.get("Default")), null, text.read(attributes),
                        format == ConnectionCatalog.Format.POSTGRESQL ? project(type) : null));
            }
            if (columns.isEmpty()) unavailable.add("columns");
            String viewDefinition = null;
            List<Map<String, Object>> indexes = List.of();
            unavailable.addAll(List.of("primaryKeys", "foreignKeys", "constraints", "generatedExpressions"));
            if (kind.contains("VIEW")) {
                viewDefinition = view(client, database, name, object, text);
                if (viewDefinition == null) unavailable.add("viewDefinition");
            } else {
                indexes = indexes(client, name, object, text, unavailable);
            }
            return new ConnectionCatalog.Relation(database, null, format == ConnectionCatalog.Format.POSTGRESQL ? "public" : null,
                    name, kind, format, text.read(nonempty(entry.get("TABLE_COMMENT"))), viewDefinition, List.copyOf(columns),
                    Map.of("primaryKeys", List.of(), "foreignKeys", List.of(), "constraints", List.of(), "indexes", indexes,
                            "dorisKeys", List.copyOf(keys)), List.copyOf(unavailable), text.truncated);
        }
    }

    private static Map<String, String> table(DorisSqlClient client, String database, String name) throws Exception {
        var entries = query(client, "SELECT TABLE_SCHEMA,TABLE_NAME,TABLE_TYPE,TABLE_COMMENT FROM internal.information_schema.tables"
                + " WHERE" + SELECTED_TABLE + " AND TABLE_SCHEMA NOT IN " + SYSTEM_DATABASES + " LIMIT 2", database, name);
        return entries.stream().filter(entry -> database.equals(entry.get("TABLE_SCHEMA")) && name.equals(entry.get("TABLE_NAME")))
                .findFirst().orElseThrow(() -> new IllegalArgumentException("CONNECTION_EXPLORER_TABLE_NOT_VISIBLE"));
    }

    private static String view(DorisSqlClient client, String database, String name, String object,
                               ConnectionCatalog.TextLimit text) throws Exception {
        // INFORMATION_SCHEMA.VIEWS returns definitions for SELECT grants alone on Doris 4.1.3.
        // Require the same grant as the server's SHOW CREATE VIEW command before returning a definition.
        try {
            if (query(client, "SHOW CREATE VIEW " + object).isEmpty()) return null;
        } catch (TaskService.Conflict denied) {
            if ("CONNECTION_EXPLORER_FORBIDDEN".equals(denied.getMessage())) return null;
            throw denied;
        }
        var rows = query(client, "SELECT VIEW_DEFINITION FROM internal.information_schema.views"
                + " WHERE" + SELECTED_TABLE + " LIMIT 1", database, name);
        return rows.isEmpty() ? null : text.read(nonempty(rows.getFirst().get("VIEW_DEFINITION")));
    }

    private static List<Map<String, Object>> indexes(DorisSqlClient client, String name, String object,
                                                      ConnectionCatalog.TextLimit text, List<String> unavailable) throws Exception {
        List<Map<String, String>> rows;
        try {
            rows = query(client, "SHOW INDEX FROM " + object);
        } catch (TaskService.Conflict denied) {
            if (!"CONNECTION_EXPLORER_FORBIDDEN".equals(denied.getMessage())) throw denied;
            unavailable.add("indexes");
            return List.of();
        }
        ensureBound(rows);
        List<Map<String, Object>> indexes = new ArrayList<>();
        boolean missingOrder = false, missingUniqueness = false;
        for (var row : rows) {
            if (!name.equals(row.get("Table"))) continue;
            Map<String, Object> index = new LinkedHashMap<>();
            index.put("name", text.read(row.get("Key_name")));
            index.put("column", text.read(row.get("Column_name")));
            index.put("method", text.read(row.get("Index_type")));
            String position = nonempty(row.get("Seq_in_index")), unique = row.get("Non_unique");
            if (position == null) missingOrder = true;
            else index.put("position", text.read(position));
            if ("0".equals(unique) || "1".equals(unique)) index.put("unique", "0".equals(unique));
            else missingUniqueness = true;
            indexes.add(index);
        }
        if (missingOrder) unavailable.add("indexColumnOrder");
        if (missingUniqueness) unavailable.add("indexUniqueness");
        return List.copyOf(indexes);
    }

    private static void ensureBound(List<?> rows) {
        if (rows.size() > ConnectionCatalog.ROW_LIMIT)
            throw new TaskService.Conflict("CONNECTION_EXPLORER_RESPONSE_TOO_LARGE");
    }

    private static DorisSqlClient open(ConnectionRegistry.Definition definition) throws Exception {
        var client = new DorisSqlClient(definition.endpoint(), definition.username(), definition.credential(), 5000);
        try {
            var identity = query(client, "SHOW VARIABLES LIKE 'version_comment'");
            String version = identity.isEmpty() ? "" : identity.getFirst().getOrDefault("Value", "");
            if (version == null || !version.startsWith("doris version doris-"))
                throw new TaskService.Conflict("CONNECTION_EXPLORER_PROFILE_MISMATCH");
            return client;
        } catch (Exception failure) {
            client.close();
            throw failure;
        }
    }

    private static List<Map<String, String>> query(DorisSqlClient client, String sql, String... parameters) throws Exception {
        try {
            return client.query(sql, parameters);
        } catch (SyncFailure failure) {
            if (failure.getCause() instanceof SQLException jdbc) {
                String state = jdbc.getSQLState(), message = jdbc.getMessage();
                if (jdbc.getErrorCode() == 1045 || state != null && state.startsWith("28"))
                    throw new TaskService.Conflict("CONNECTION_EXPLORER_AUTHENTICATION_REJECTED");
                if ("42501".equals(state) || jdbc.getErrorCode() == 1142 || jdbc.getErrorCode() == 1227
                        || jdbc.getErrorCode() == 1105 && message != null && message.contains("command denied to user"))
                    throw new TaskService.Conflict("CONNECTION_EXPLORER_FORBIDDEN");
                if (jdbc instanceof java.sql.SQLTimeoutException || "HYT00".equals(state))
                    throw new TaskService.Conflict("CONNECTION_EXPLORER_TIMEOUT");
                if (state != null && state.startsWith("08"))
                    throw new TaskService.Conflict("CONNECTION_EXPLORER_NETWORK_UNAVAILABLE");
            }
            throw failure;
        }
    }

    private static int afterPosition(String value) {
        if (value == null) return 0;
        try {
            int position = Integer.parseInt(value);
            if (position > 0 && value.equals(Integer.toString(position))) return position;
        } catch (NumberFormatException ignored) { }
        throw invalid();
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("CONNECTION_EXPLORER_SELECTION_INVALID");
    }

    private static String quote(String value) {
        return "`" + value.replace("`", "``") + "`";
    }

    private static String nonempty(String value) {
        return value == null || value.isBlank() ? null : value;
    }

    private static String keyModel(String marker) {
        if (marker == null) return null;
        return switch (marker) {
            case "DUP" -> "DUPLICATE_KEY";
            case "UNI" -> "UNIQUE_KEY";
            case "AGG" -> "AGGREGATE_KEY";
            default -> null;
        };
    }

    private static ConnectionCatalog.Projection project(String nativeType) {
        if (nativeType == null || nativeType.isBlank())
            return new ConnectionCatalog.Projection(null, "UNMAPPED", "NATIVE_TYPE_UNAVAILABLE");
        String type = nativeType.toLowerCase(Locale.ROOT).replace(" ", "");
        String base = type.split("[<(]", 2)[0];
        return switch (base) {
            case "boolean" -> mapped("boolean");
            case "tinyint", "smallint" -> mapped("smallint");
            case "int", "integer" -> mapped("integer");
            case "bigint" -> mapped("bigint");
            case "largeint" -> review("numeric(39,0)", "CHECK_NATIVE_PRECISION");
            case "float" -> mapped("real");
            case "double" -> mapped("double precision");
            case "decimal", "decimalv2", "decimalv3", "decimal256" -> {
                String numeric = "numeric" + type.substring(base.length());
                yield numeric.matches("numeric(?:\\([0-9]+,[0-9]+\\))?") ? mapped(numeric)
                        : review("numeric", "CHECK_NATIVE_PRECISION");
            }
            case "char", "varchar", "string", "text" -> review("text", "CHECK_COLLATION");
            case "date", "datev2" -> mapped("date");
            case "datetime", "datetimev2" -> review("timestamp" + type.substring(base.length()), "CHECK_SOURCE_TIME_ZONE");
            case "json", "variant" -> review("jsonb", "CHECK_JSON_REPRESENTATION");
            default -> new ConnectionCatalog.Projection(null, "UNMAPPED", "NO_SAFE_NATIVE_MAPPING");
        };
    }

    private static ConnectionCatalog.Projection mapped(String type) {
        return new ConnectionCatalog.Projection(type, "MAPPED", null);
    }

    private static ConnectionCatalog.Projection review(String type, String reason) {
        return new ConnectionCatalog.Projection(type, "REVIEW_REQUIRED", reason);
    }
}
