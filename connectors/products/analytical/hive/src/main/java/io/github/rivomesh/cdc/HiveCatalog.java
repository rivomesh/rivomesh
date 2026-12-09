package io.github.rivomesh.cdc;

import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.AnalyticalSqlSession;
import io.github.rivomesh.api.AnalyticalCatalog;
import io.github.rivomesh.api.NativeSnapshotProvider.Login;
import java.net.URI;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeSet;

/** Bounded HiveServer2 metadata through the existing binary transport. */
final class HiveCatalog {
    private enum Section { COLUMNS, PARTITIONS, DETAILS, PARAMETERS, VIEW, OTHER }
    private static final int MAX_RESPONSE = 512 * 1024;
    private static final int TABLE_SCAN_LIMIT = 12;

    record TablePage(List<AnalyticalCatalog.Item> items, String next) {}

    private HiveCatalog() {}

    static AnalyticalCatalog.Kind kind(String database, String schema, String table, String after) {
        if (schema != null || table != null && database == null || !identifier(database) || !identifier(table))
            throw invalid();
        if (database != null) position(after);
        return database == null ? AnalyticalCatalog.Kind.CATALOG :
                table == null ? AnalyticalCatalog.Kind.TABLE : AnalyticalCatalog.Kind.COLUMN;
    }

    static List<AnalyticalCatalog.Item> browse(Login definition, AnalyticalCatalog.Kind kind,
                                               String database, String table, String after, int limit) throws Exception {
        String scope = database(definition, database);
        try (var client = open(definition)) {
            return switch (kind) {
                case CATALOG -> after == null || scope.compareTo(after) > 0
                        ? List.of(new AnalyticalCatalog.Item(scope, null, null)) : List.of();
                case COLUMN -> {
                    var relation = describe(client, database, table, false);
                    int cursor = position(after);
                    yield relation.columns().stream().filter(column -> column.position() > cursor).limit(limit)
                            .map(column -> new AnalyticalCatalog.Item(column.name(), column.nativeType(),
                                    column.position())).toList();
                }
                default -> throw invalid();
            };
        }
    }

    static TablePage tablePage(Login definition, String database, String after, int limit) throws Exception {
        database(definition, database);
        try (var client = open(definition)) {
            List<String> inventory = List.copyOf(tables(client, database));
            var views = names(query(client, "SHOW VIEWS IN " + quote(database)), "tab_name");
            int position = position(after);
            List<AnalyticalCatalog.Item> items = new ArrayList<>();
            for (int visited = 0; position < inventory.size() && visited < TABLE_SCAN_LIMIT && items.size() < limit; visited++) {
                String table = inventory.get(position++);
                // SQL-standard authorization checks DESCRIBE even when SHOW TABLES reveals ungranted names.
                if (canDescribe(client, database, table))
                    items.add(new AnalyticalCatalog.Item(table, views.contains(table) ? "VIEW" : "TABLE", null));
            }
            return new TablePage(List.copyOf(items), position < inventory.size() ? Integer.toString(position) : null);
        }
    }

    private static boolean canDescribe(AnalyticalSqlSession client, String database, String table) throws Exception {
        try {
            return !query(client, "DESCRIBE " + quote(database) + "." + quote(table)).isEmpty();
        } catch (AnalyticalCatalog.Conflict denied) {
            if ("CONNECTION_EXPLORER_FORBIDDEN".equals(denied.getMessage())) return false;
            throw denied;
        }
    }

    static AnalyticalCatalog.Relation describe(Login definition, String database, String table,
                                                boolean postgres) throws Exception {
        database(definition, database);
        try (var client = open(definition)) {
            return describe(client, database, table, postgres);
        }
    }

    private static AnalyticalCatalog.Relation describe(AnalyticalSqlSession client, String database, String table,
                                                        boolean postgres) throws Exception {
        if (!tables(client, database).contains(table)) throw notVisible();
        var rows = query(client, "DESCRIBE FORMATTED " + quote(database) + "." + quote(table));
        var bounded = new AnalyticalCatalog.TextLimit();
        var columns = new ArrayList<AnalyticalCatalog.Column>();
        List<Map<String, Object>> partitionKeys = new ArrayList<>();
        var section = Section.COLUMNS;
        String type = null;
        String comment = null;
        String definition = null;
        for (var row : rows) {
            String name = trimmed(row.get("col_name"));
            String value = trimmed(row.get("data_type"));
            String note = trimmed(row.get("comment"));
            if ("# Partition Information".equals(name)) section = Section.PARTITIONS;
            else if ("# Detailed Table Information".equals(name)) section = Section.DETAILS;
            else if ("# View Information".equals(name)) section = Section.VIEW;
            else if (name != null && name.startsWith("#") && !name.equals("# col_name")) section = Section.OTHER;
            else if (section == Section.DETAILS && "Table Type:".equals(name)) type = value;
            else if (section == Section.DETAILS && "Table Parameters:".equals(name)) section = Section.PARAMETERS;
            else if (section == Section.PARAMETERS && name == null && "comment".equals(value)) comment = note;
            else if (section == Section.VIEW && "Original Query:".equals(name)) definition = value;
            else if ((section == Section.COLUMNS || section == Section.PARTITIONS) && name != null
                    && !name.startsWith("#") && value != null) {
                if (columns.size() == AnalyticalCatalog.ROW_LIMIT)
                    throw new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_RESPONSE_TOO_LARGE");
                int ordinal = columns.size() + 1;
                boolean partition = section == Section.PARTITIONS;
                if (partition) partitionKeys.add(Map.of("column", name, "position", ordinal));
                columns.add(new AnalyticalCatalog.Column(name, bounded.read(value), ordinal, true, bounded.read(note),
                        null, null, partition ? "PARTITION_KEY" : null,
                        postgres ? project(value) : null));
            }
        }
        if (type == null || columns.isEmpty()) throw notVisible();
        var unavailable = new ArrayList<>(List.of("nullability", "defaultExpressions", "generatedExpressions", "primaryKeys",
                "foreignKeys", "constraints", "indexes"));
        if (type.contains("VIEW") && definition == null) unavailable.add("viewDefinition");
        return new AnalyticalCatalog.Relation(database, table, type, bounded.read(comment), bounded.read(definition), List.copyOf(columns),
                Map.of("primaryKeys", List.of(), "foreignKeys", List.of(), "constraints", List.of(), "indexes", List.of(),
                        "partitionKeys", List.copyOf(partitionKeys)), List.copyOf(unavailable), bounded.truncated());
    }

    private static TreeSet<String> tables(AnalyticalSqlSession client, String database) throws Exception {
        return names(query(client, "SHOW TABLES IN " + quote(database)), "tab_name");
    }

    private static TreeSet<String> names(List<Map<String, String>> rows, String label) {
        var result = new TreeSet<String>();
        for (var row : rows) {
            String name = row.get(label);
            if (name == null && row.size() == 1) name = row.values().iterator().next();
            if (name == null) throw new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_QUERY_FAILED");
            if (identifier(name)) result.add(name);
        }
        return result;
    }

    private static AnalyticalSqlSession open(Login definition) throws Exception {
        var client = new HiveSqlClient(definition.endpoint(), definition.username(), definition.credential(), 5, 8192, MAX_RESPONSE);
        try {
            var rows = query(client, "SELECT VERSION() AS rivomesh_catalog_version, CURRENT_DATABASE() AS rivomesh_database");
            String version = rows.isEmpty() ? null : rows.getFirst().get("rivomesh_catalog_version");
            if (version == null || !version.matches("[0-9]+\\.[0-9]+\\.[0-9]+(?:[-A-Za-z0-9.]*) r[0-9a-fA-F]{7,64}"))
                throw new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_PROFILE_MISMATCH");
            if (!database(definition, null).equals(rows.getFirst().get("rivomesh_database")))
                throw new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_SCOPE_NOT_VISIBLE");
            return client;
        } catch (Exception failure) {
            client.close();
            throw failure;
        }
    }

    static String database(Login definition, String requested) {
        String endpoint = definition.endpoint();
        if (!endpoint.startsWith("jdbc:hive2://")) throw invalid();
        String path = URI.create(endpoint.substring(5).split(";", 2)[0]).getPath();
        if (path == null || !path.matches("/[A-Za-z][A-Za-z0-9_]{0,127}")) throw invalid();
        String database = path.substring(1).toLowerCase(Locale.ROOT);
        if (requested != null && !database.equals(requested))
            throw new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_SCOPE_NOT_VISIBLE");
        return database;
    }

    private static List<Map<String, String>> query(AnalyticalSqlSession client, String sql) throws Exception {
        try {
            return client.query(sql);
        } catch (Exception failure) {
            Throwable cause = failure;
            for (int depth = 0; cause != null && depth < 8; depth++, cause = cause.getCause()) {
                if (cause instanceof javax.security.sasl.AuthenticationException || cause.getMessage() != null
                        && cause.getMessage().contains("Error validating the login"))
                    throw new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_AUTHENTICATION_REJECTED");
            }
            if (failure instanceof SyncFailure && failure.getCause() instanceof SQLException jdbc) {
                String state = jdbc.getSQLState(), message = jdbc.getMessage();
                if (state != null && state.startsWith("28"))
                    throw new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_AUTHENTICATION_REJECTED");
                if ("42501".equals(state) || message != null && message.contains("HiveAccessControlException Permission denied"))
                    throw new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_FORBIDDEN");
                if (jdbc instanceof java.sql.SQLTimeoutException || "HYT00".equals(state))
                    throw new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_TIMEOUT");
                if (state != null && state.startsWith("08"))
                    throw new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_NETWORK_UNAVAILABLE");
            }
            if (failure instanceof IllegalStateException && ("HIVE_RESPONSE_LIMIT".equals(failure.getMessage())
                    || "HIVE_CATALOG_LIMIT".equals(failure.getMessage())))
                throw new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_RESPONSE_TOO_LARGE");
            throw failure;
        }
    }

    private static String quote(String value) {
        if (value == null || !identifier(value)) throw invalid();
        return "`" + value + "`";
    }

    private static String trimmed(String value) {
        return value == null || value.isBlank() ? null : value.strip();
    }

    private static boolean identifier(String value) {
        return value == null || value.matches("[A-Za-z_][A-Za-z0-9_]{0,127}");
    }

    private static int position(String value) {
        if (value == null) return 0;
        try {
            int ordinal = Integer.parseInt(value);
            if (ordinal > 0 && value.equals(Integer.toString(ordinal))) return ordinal;
        } catch (NumberFormatException ignored) { }
        throw invalid();
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("CONNECTION_EXPLORER_SELECTION_INVALID");
    }

    private static IllegalArgumentException notVisible() {
        return new IllegalArgumentException("CONNECTION_EXPLORER_TABLE_NOT_VISIBLE");
    }

    private static AnalyticalCatalog.Projection project(String nativeType) {
        String type = nativeType.toLowerCase(Locale.ROOT);
        String base = type.split("[<(]", 2)[0];
        return switch (base) {
            case "boolean" -> mapped("boolean");
            case "tinyint", "smallint" -> mapped("smallint");
            case "int" -> mapped("integer");
            case "bigint" -> mapped("bigint");
            case "float" -> mapped("real");
            case "double" -> mapped("double precision");
            case "binary" -> mapped("bytea");
            case "date" -> mapped("date");
            case "char", "varchar", "string" -> review("text", "CHECK_COLLATION");
            case "decimal" -> {
                String numeric = "numeric" + type.substring(base.length()).replace(" ", "");
                yield numeric.matches("numeric(?:\\([0-9]+,[0-9]+\\))?") ? mapped(numeric)
                        : review("numeric", "CHECK_NATIVE_PRECISION");
            }
            case "timestamp" -> review("timestamp", "CHECK_NATIVE_PRECISION");
            case "timestamp with local time zone" -> review("timestamptz", "CHECK_SOURCE_TIME_ZONE");
            default -> new AnalyticalCatalog.Projection(null, "UNMAPPED", "NO_SAFE_NATIVE_MAPPING");
        };
    }

    private static AnalyticalCatalog.Projection mapped(String type) {
        return new AnalyticalCatalog.Projection(type, "MAPPED", null);
    }

    private static AnalyticalCatalog.Projection review(String type, String reason) {
        return new AnalyticalCatalog.Projection(type, "REVIEW_REQUIRED", reason);
    }
}
