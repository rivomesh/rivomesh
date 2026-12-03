package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import com.mongodb.MongoSecurityException;
import com.mongodb.MongoTimeoutException;
import com.mongodb.client.MongoClient;
import io.github.rivomesh.Model;
import io.github.rivomesh.cdc.HBaseRest;
import io.github.rivomesh.cdc.OpenSearchHttp;
import io.github.rivomesh.cdc.QdrantHttp;
import io.github.rivomesh.cdc.ParquetFiles;
import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.cdc.MongoConnections;
import org.bson.Document;
import redis.clients.jedis.exceptions.JedisConnectionException;
import redis.clients.jedis.exceptions.JedisDataException;
import redis.clients.jedis.params.ScanParams;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/** Read-only native queries using a saved connection's endpoint and selected credential role. */
final class NativeDataWorkspace {
    private static final Set<String> PRODUCTS = Set.of("REDIS", "MONGODB", "HBASE", "OPENSEARCH", "QDRANT", "PARQUET");
    private static final int CELL_LIMIT = 8_192;
    private static final int RESPONSE_LIMIT = 262_144;
    private static final int QUERY_MILLIS = 5_000;
    private NativeDataWorkspace() {}

    static boolean supports(String product) { return PRODUCTS.contains(product) || MountedFileWorkspace.supports(product); }

    static void validateEndpoint(String product, String endpoint) {
        try {
            if ("MONGODB".equals(product)) {
                MongoConnections.address(endpoint);
                return;
            }
            if ("REDIS".equals(product)) {
                RedisStreamExplorer.address(endpoint);
                return;
            }
            if ("OPENSEARCH".equals(product)) OpenSearchHttp.address(endpoint);
            else if ("QDRANT".equals(product)) QdrantHttp.address(endpoint);
            else if ("PARQUET".equals(product)) ParquetFiles.dataset(endpoint);
            else HBaseRest.endpoint(endpoint);
        } catch (RuntimeException invalid) {
            throw new IllegalArgumentException("CONNECTION_ENDPOINT_INVALID");
        }
    }

    static String probe(ConnectionRegistry.Definition definition) {
        try {
            switch (definition.product()) {
                case "REDIS" -> {
                    try (var client = RedisStreamExplorer.connect(definition)) {
                        if (!"PONG".equals(client.ping())) return "CONNECTION_PROFILE_MISMATCH";
                    }
                }
                case "MONGODB" -> {
                    try (var client = mongo(definition)) {
                        client.getDatabase(mongoDatabase(definition)).runCommand(new Document("ping", 1));
                    }
                }
                case "OPENSEARCH" -> search(definition).cluster();
                case "QDRANT" -> vector(definition).version();
                case "PARQUET" -> {
                    ParquetFiles.directory(definition.endpoint());
                    try (var db = ParquetFiles.engine()) { }
                }
                case "HBASE" -> {
                    if (!hbase(definition, "/version/cluster").path("Version").asText().matches("[0-9]+[.][0-9]+[.][0-9]+.*"))
                        return "CONNECTION_PROFILE_MISMATCH";
                }
                default -> throw invalid();
            }
            return "CONNECTION_REACHABLE";
        } catch (Exception failure) {
            return connectionCode(failure);
        }
    }

    static NativeSqlWorkspace.Tabular execute(ConnectionRegistry.Definition definition, String input, int limit) throws SQLException {
        if (MountedFileWorkspace.supports(definition.product())) return MountedFileWorkspace.execute(definition, input, limit);
        try {
            if ("OPENSEARCH".equals(definition.product()) && !input.stripLeading().startsWith("{"))
                return openSearchSql(definition, input, limit);
            if ("PARQUET".equals(definition.product()) && !input.stripLeading().startsWith("{"))
                return parquetSql(definition, input, limit);
            JsonNode request = Model.JSON.reader().with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .readTree(input);
            if (request == null || !request.isObject()) throw invalid();
            return switch (definition.product()) {
                case "REDIS" -> redisQuery(definition, request, limit);
                case "MONGODB" -> mongoQuery(definition, request, limit);
                case "HBASE" -> hbaseQuery(definition, request, limit);
                case "OPENSEARCH" -> openSearchQuery(definition, request, limit);
                case "QDRANT" -> qdrantQuery(definition, request, limit);
                case "PARQUET" -> parquetQuery(definition, request, limit);
                default -> throw invalid();
            };
        } catch (com.fasterxml.jackson.core.JsonProcessingException invalid) {
            throw invalid();
        } catch (IllegalArgumentException invalid) {
            if (("OPENSEARCH".equals(definition.product()) || "PARQUET".equals(definition.product())) && invalid.getMessage() != null
                    && invalid.getMessage().matches("(?:OPENSEARCH|PARQUET)_WORKSPACE_[A-Z_]+")) throw invalid;
            throw invalid();
        } catch (Exception failure) {
            if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
            String code = connectionCode(failure);
            throw new TaskService.Conflict("CONNECTION_PROBE_FAILED".equals(code) ? "DATA_WORKSPACE_QUERY_FAILED" : code);
        }
    }

    private static NativeSqlWorkspace.Tabular redisQuery(ConnectionRegistry.Definition definition, JsonNode request, int limit) {
        fields(request, "operation", "key", "cursor", "pattern");
        String operation = arg(request, "operation");
        try (var client = RedisStreamExplorer.connect(definition)) {
            if ("scan".equals(operation)) {
                if (request.has("key")) throw invalid();
                String cursor = request.has("cursor") ? arg(request, "cursor") : "0";
                if (!cursor.matches("[0-9]{1,20}")) throw invalid();
                var scan = new ScanParams().count(Math.min(48, limit));
                if (request.has("pattern")) scan.match(arg(request, "pattern"));
                var page = client.scan(cursor, scan);
                // Never discard entries from a cursor page. Redis COUNT is a hint.
                if (page.getResult().size() > 200) throw new TaskService.Conflict("SQL_WORKSPACE_RESPONSE_LIMIT");
                return new NativeSqlWorkspace.Tabular(List.of("cursor", "key"), page.getResult().isEmpty()
                        ? List.of(java.util.Arrays.asList(page.getCursor(), null))
                        : page.getResult().stream().map(key -> List.of(page.getCursor(), bounded(key))).toList(), null, false);
            }
            if (request.has("cursor") || request.has("pattern")) throw invalid();
            String key = arg(request, "key");
            String result = switch (operation) {
                case "get" -> {
                    if (!client.exists(key)) yield null;
                    yield client.getrange(key, 0, CELL_LIMIT);
                }
                case "type" -> client.type(key);
                case "ttl" -> String.valueOf(client.ttl(key));
                case "exists" -> String.valueOf(client.exists(key));
                case "strlen" -> String.valueOf(client.strlen(key));
                case "hlen" -> String.valueOf(client.hlen(key));
                case "llen" -> String.valueOf(client.llen(key));
                case "scard" -> String.valueOf(client.scard(key));
                case "zcard" -> String.valueOf(client.zcard(key));
                case "xlen" -> String.valueOf(client.xlen(key));
                default -> throw invalid();
            };
            return new NativeSqlWorkspace.Tabular(List.of("key", "value"),
                    List.of(java.util.Arrays.asList(key, bounded(result))), null, result != null && result.length() > CELL_LIMIT);
        }
    }

    private static String mongoDatabase(ConnectionRegistry.Definition definition) {
        return MongoConnections.address(definition.endpoint()).getDatabase();
    }

    private static MongoClient mongo(ConnectionRegistry.Definition definition) {
        if (!definition.username().isEmpty() && definition.credential() == null)
            throw new TaskService.Conflict("CONNECTION_AUTHENTICATION_REJECTED");
        return MongoConnections.open(definition.endpoint(), definition.username(), definition.credential(), QUERY_MILLIS);
    }

    static List<ConnectionExplorer.Item> mongoCatalog(ConnectionRegistry.Definition definition,
            ConnectionExplorer.BrowseSelection scope) {
        String database = mongoDatabase(definition);
        if (scope.catalog() != null && !database.equals(scope.catalog()))
            throw new TaskService.Conflict("CONNECTION_EXPLORER_SCOPE_NOT_VISIBLE");
        try (var client = mongo(definition)) {
            var db = client.getDatabase(database);
            if (scope.catalog() == null) {
                db.runCommand(new Document("ping", 1));
                return scope.after() == null || database.compareTo(scope.after()) > 0
                        ? List.of(new ConnectionExplorer.Item(database, null, null)) : List.of();
            }
            var filter = new Document("type", "collection");
            if (scope.after() != null) filter.append("name", new Document("$gt", scope.after()));
            var names = new java.util.TreeSet<String>();
            try (var cursor = db.listCollections().filter(filter).batchSize(64).maxTime(QUERY_MILLIS, TimeUnit.MILLISECONDS)
                    .iterator()) {
                int count = 0;
                while (cursor.hasNext()) {
                    if (++count > 2_000) throw new TaskService.Conflict("CONNECTION_EXPLORER_NAMESPACE_TOO_LARGE");
                    String name = cursor.next().getString("name");
                    if (MongoConnections.applicationCollection(name)) names.add(name);
                }
            }
            return names.stream().limit(scope.limit() + 1L)
                    .map(name -> new ConnectionExplorer.Item(name, "TABLE", null)).toList();
        } catch (Exception failure) {
            String code = connectionCode(failure);
            throw new TaskService.Conflict("CONNECTION_PROBE_FAILED".equals(code) ? "CONNECTION_EXPLORER_QUERY_FAILED" : code);
        }
    }

    private static NativeSqlWorkspace.Tabular mongoQuery(ConnectionRegistry.Definition definition, JsonNode request, int limit) {
        fields(request, "operation", "collection", "equals");
        try (var client = mongo(definition)) {
            var database = client.getDatabase(mongoDatabase(definition));
            var rows = new ArrayList<List<String>>();
            String operation = arg(request, "operation");
            if ("collections".equals(operation)) {
                if (request.size() != 1) throw invalid();
                try (var cursor = database.listCollectionNames().batchSize(limit + 1).maxTime(QUERY_MILLIS, TimeUnit.MILLISECONDS).iterator()) {
                    while (rows.size() <= limit && cursor.hasNext()) rows.add(List.of(bounded(cursor.next())));
                }
                return table(List.of("collection"), rows, limit);
            }
            if (!"find".equals(operation)) throw invalid();
            String collection = arg(request, "collection");
            if (collection.startsWith("system.") || collection.indexOf('$') >= 0) throw invalid();
            Document predicate = new Document();
            if (request.has("equals")) {
                JsonNode filter = request.get("equals");
                if (!filter.isObject() || filter.size() > 16) throw invalid();
                filter.fields().forEachRemaining(entry -> {
                    if (!entry.getKey().matches("[A-Za-z_][A-Za-z0-9_.]{0,127}")) throw invalid();
                    var value = entry.getValue();
                    Object scalar;
                    if (value.isNull()) scalar = null;
                    else if (value.isTextual()) scalar = value.textValue();
                    else if (value.isBoolean()) scalar = value.booleanValue();
                    else if (value.isIntegralNumber() && value.canConvertToLong()) scalar = value.longValue();
                    else if (value.isFloatingPointNumber() && Double.isFinite(value.doubleValue())) scalar = value.doubleValue();
                    else throw invalid();
                    predicate.put(entry.getKey(), scalar);
                });
            }
            int chars = 0;
            boolean truncated = false;
            try (var cursor = database.getCollection(collection).find(predicate).sort(new Document("_id", 1))
                    .limit(limit + 1).batchSize(1).maxTime(QUERY_MILLIS, TimeUnit.MILLISECONDS).iterator()) {
                while (rows.size() < limit && cursor.hasNext()) {
                    String value = cursor.next().toJson();
                    String display = bounded(value);
                    chars += display.length();
                    if (chars > RESPONSE_LIMIT) return new NativeSqlWorkspace.Tabular(List.of("document"), List.copyOf(rows), null, true);
                    truncated |= !value.equals(display);
                    rows.add(List.of(display));
                }
                truncated |= cursor.hasNext();
            }
            return new NativeSqlWorkspace.Tabular(List.of("document"), List.copyOf(rows), null, truncated);
        }
    }

    private static NativeSqlWorkspace.Tabular hbaseQuery(ConnectionRegistry.Definition definition, JsonNode request, int limit)
            throws Exception {
        fields(request, "operation", "table", "row");
        String operation = arg(request, "operation");
        var rows = new ArrayList<List<String>>();
        if ("tables".equals(operation)) {
            if (request.size() != 1) throw invalid();
            for (var table : hbase(definition, "/").path("table")) {
                rows.add(List.of(bounded(table.path("name").asText())));
                if (rows.size() > limit) break;
            }
            return table(List.of("table"), rows, limit);
        }
        if (!"get".equals(operation)) throw invalid();
        String table = arg(request, "table");
        if (!table.matches("(?:[A-Za-z0-9_]+:)?[A-Za-z0-9_][A-Za-z0-9_.-]*")) throw invalid();
        String row = arg(request, "row");
        // Asterisk has range semantics in the HBase REST row API. Slashes separate row/column/version.
        if (row.equals(".") || row.equals("..") || row.contains("*") || row.contains("/") || row.contains("%")) throw invalid();
        JsonNode response = hbase(definition, "/" + segment(table) + "/" + segment(row));
        for (var record : response.path("Row")) {
            for (var cell : record.path("Cell")) {
                rows.add(List.of(bounded(record.path("key").asText()), bounded(cell.path("column").asText()),
                        cell.path("timestamp").asText(), bounded(cell.path("$").asText())));
                if (rows.size() > limit) return table(List.of("row_base64", "column_base64", "timestamp", "value_base64"), rows, limit);
            }
        }
        return table(List.of("row_base64", "column_base64", "timestamp", "value_base64"), rows, limit);
    }

    private static JsonNode hbase(ConnectionRegistry.Definition definition, String path) throws Exception {
        var rest = new HBaseRest(definition.endpoint(), definition.username(), definition.credential());
        try { return rest.get(path, RESPONSE_LIMIT); }
        catch (HBaseRest.ResponseError failure) {
            if (failure.status == 401 || failure.status == 403)
                throw new TaskService.Conflict("CONNECTION_AUTHENTICATION_REJECTED");
            if (failure.status == 404 && !path.startsWith("/version"))
                throw new TaskService.Conflict("DATA_WORKSPACE_OBJECT_NOT_FOUND");
            if (failure.status == 413) throw new TaskService.Conflict("SQL_WORKSPACE_RESPONSE_LIMIT");
            throw new TaskService.Conflict("CONNECTION_PROFILE_MISMATCH");
        }
    }

    static List<ConnectionExplorer.Item> hbaseCatalog(ConnectionRegistry.Definition definition,
                                                       ConnectionExplorer.BrowseSelection selection) throws Exception {
        String catalog = selection.catalog();
        if (selection.table() != null) {
            String path = HBaseRest.tablePath(catalog, selection.table());
            JsonNode families = hbase(definition, "/" + path + "/schema").path("ColumnSchema");
            int first = selection.after() == null ? 0 : Integer.parseInt(selection.after());
            var result = new ArrayList<ConnectionExplorer.Item>();
            for (int index = first; index < families.size() && result.size() <= selection.limit(); index++)
                result.add(new ConnectionExplorer.Item(families.get(index).path("name").asText(), "COLUMN FAMILY", index + 1));
            return List.copyOf(result);
        }
        var names = new java.util.TreeSet<String>();
        for (var table : hbase(definition, "/").path("table")) {
            var parts = table.path("name").asText().split(":", 2);
            String namespace = parts.length == 1 ? "default" : parts[0];
            String name = parts[parts.length - 1];
            if (!HBaseRest.namespace(namespace) || "hbase".equals(namespace) || !HBaseRest.table(name)) continue;
            if (catalog == null) names.add(namespace);
            else if (catalog.equals(namespace)) names.add(name);
        }
        return names.stream().filter(name -> selection.after() == null || name.compareTo(selection.after()) > 0)
                .limit(selection.limit() + 1L)
                .map(name -> new ConnectionExplorer.Item(name, catalog == null ? null : "TABLE", null)).toList();
    }

    static List<ConnectionExplorer.Item> parquetCatalog(ConnectionRegistry.Definition definition,
                                                          ConnectionExplorer.BrowseSelection selection) throws Exception {
        var root = ParquetFiles.directory(definition.endpoint());
        var names = selection.catalog() == null ? List.of("parquet") : ParquetFiles.files(root);
        return names.stream().filter(name -> selection.after() == null || name.compareTo(selection.after()) > 0)
                .limit(selection.limit() + 1L).map(name -> new ConnectionExplorer.Item(name,
                        selection.catalog() == null ? null : "TABLE", null)).toList();
    }

    private static NativeSqlWorkspace.Tabular parquetQuery(ConnectionRegistry.Definition definition, JsonNode input, int limit) throws Exception {
        fields(input, "operation");
        if (!"files".equals(arg(input, "operation"))) throw invalid();
        var root = ParquetFiles.directory(definition.endpoint());
        return table(List.of("file"), ParquetFiles.files(root).stream().limit(limit + 1L).map(List::of).toList(), limit);
    }

    private static NativeSqlWorkspace.Tabular parquetSql(ConnectionRegistry.Definition definition, String input, int limit) throws Exception {
        var scoped = WorkspaceSelectLimit.parquetSelect(input, limit);
        var file = ParquetFiles.file(ParquetFiles.directory(definition.endpoint()), scoped.object());
        try (var db = ParquetFiles.engine(); var sql = db.createStatement()) {
            ParquetFiles.checkFileSize(file);
            // The scoped parser admits only lowercase ASCII letters, digits and underscores in the file name.
            sql.execute("CREATE TEMP TABLE \"" + scoped.object() + "\" AS SELECT * FROM read_parquet("
                    + ParquetFiles.literal(file) + ")");
            sql.execute("SET enable_external_access=false");
            try (var result = sql.executeQuery(scoped.statement().sql())) {
                var columns = new ArrayList<String>();
                var meta = result.getMetaData();
                for (int i = 1; i <= meta.getColumnCount(); i++) columns.add(bounded(meta.getColumnLabel(i)));
                var rows = new ArrayList<List<String>>();
                while (result.next() && rows.size() <= limit) {
                    var row = new ArrayList<String>();
                    for (int i = 1; i <= columns.size(); i++) row.add(bounded(result.getString(i)));
                    rows.add(java.util.Collections.unmodifiableList(row));
                }
                return table(columns, rows, limit);
            }
        }
    }

    private static QdrantHttp vector(ConnectionRegistry.Definition definition) {
        return new QdrantHttp(definition.endpoint(), definition.credential());
    }

    static List<ConnectionExplorer.Item> qdrantCatalog(ConnectionRegistry.Definition definition,
                                                         ConnectionExplorer.BrowseSelection selection) throws Exception {
        var server = vector(definition);
        server.version();
        var names = selection.catalog() == null ? List.of("collections") : server.collections(false);
        return names.stream().filter(name -> selection.after() == null || name.compareTo(selection.after()) > 0)
                .limit(selection.limit() + 1L).map(name -> new ConnectionExplorer.Item(name,
                        selection.catalog() == null ? null : "TABLE", null)).toList();
    }

    private static NativeSqlWorkspace.Tabular qdrantQuery(ConnectionRegistry.Definition definition,
                                                            JsonNode request, int limit) throws Exception {
        fields(request, "operation", "collection", "offset");
        String operation = arg(request, "operation");
        var server = vector(definition);
        server.version();
        if ("collections".equals(operation) && request.size() == 1)
            return table(List.of("collection"), server.collections(true).stream().limit(limit + 1L).map(List::of).toList(), limit);
        String collection = arg(request, "collection");
        if (!"scroll".equals(operation) || !QdrantHttp.business(collection)) throw invalid();
        JsonNode offset = request.has("offset") ? QdrantHttp.pointId(arg(request, "offset")) : null;
        var results = server.scroll(collection, Math.min(20, limit), offset);
        var rows = new ArrayList<List<String>>();
        var next = results.path("next_page_offset");
        for (var point : results.path("points"))
            rows.add(List.of(point.path("id").asText(), bounded(point.path("vector").toString()),
                    bounded(point.path("payload").toString()), next.asText("")));
        return new NativeSqlWorkspace.Tabular(List.of("point_id", "vector", "payload", "next_offset"), List.copyOf(rows), null,
                !next.isMissingNode() && !next.isNull());
    }

    private static OpenSearchHttp search(ConnectionRegistry.Definition definition) {
        return new OpenSearchHttp(definition.endpoint(), definition.username(), definition.credential());
    }

    static List<ConnectionExplorer.Item> openSearchCatalog(ConnectionRegistry.Definition definition,
                                                           ConnectionExplorer.BrowseSelection selection) throws Exception {
        var server = search(definition);
        server.cluster();
        var names = selection.catalog() == null ? List.of("indices") : server.indices(false);
        return names.stream().filter(name -> selection.after() == null || name.compareTo(selection.after()) > 0)
                .limit(selection.limit() + 1L).map(name -> new ConnectionExplorer.Item(name,
                        selection.catalog() == null ? null : "TABLE", null)).toList();
    }

    private static NativeSqlWorkspace.Tabular openSearchQuery(ConnectionRegistry.Definition definition,
                                                               JsonNode request, int limit) throws Exception {
        fields(request, "operation", "index");
        String operation = arg(request, "operation");
        var server = search(definition);
        server.cluster();
        if ("indices".equals(operation) && request.size() == 1) {
            return table(List.of("index"), server.indices(true).stream().limit(limit + 1L)
                    .map(List::of).toList(), limit);
        }
        if (!"search".equals(operation)) throw invalid();
        int page = Math.min(20, limit);
        var rows = new ArrayList<List<String>>();
        for (var hit : server.search(arg(request, "index"), page + 1))
            rows.add(List.of(hit.path("_id").asText(), bounded(hit.path("_source").toString())));
        return table(List.of("_id", "_source"), rows, page);
    }

    private static NativeSqlWorkspace.Tabular openSearchSql(ConnectionRegistry.Definition definition,
                                                             String input, int limit) throws Exception {
        var statement = WorkspaceSelectLimit.openSearchSelect(input, limit);
        var server = search(definition);
        server.cluster();
        var response = server.json("POST", "/_plugins/_sql?format=jdbc", Map.of("query", statement.sql()));
        var schema = response.path("schema");
        var records = response.path("datarows");
        if (!schema.isArray() || schema.isEmpty() || schema.size() > 128 || !records.isArray())
            throw new TaskService.Conflict("OPENSEARCH_RESPONSE_INVALID");
        var columns = new ArrayList<String>();
        for (var field : schema) columns.add(bounded(field.path("alias").asText(field.path("name").asText())));
        var rows = new ArrayList<List<String>>();
        for (var record : records) {
            if (!record.isArray() || record.size() != columns.size())
                throw new TaskService.Conflict("OPENSEARCH_RESPONSE_INVALID");
            var row = new ArrayList<String>();
            for (var value : record) row.add(value.isNull() ? null : bounded(value.isTextual() ? value.asText() : value.toString()));
            rows.add(java.util.Collections.unmodifiableList(row));
            if (rows.size() > limit) break;
        }
        return table(columns, rows, limit);
    }

    private static String connectionCode(Throwable failure) {
        for (var error = failure; error != null; error = error.getCause()) {
            if (error instanceof TaskService.Conflict conflict) return conflict.getMessage();
            if (error instanceof IllegalStateException && error.getMessage() != null
                    && error.getMessage().matches("PARQUET_[A-Z_]+")) return error.getMessage();
            if (error instanceof SyncFailure sync && (sync.code.startsWith("OPENSEARCH_") || sync.code.startsWith("QDRANT_"))) return sync.code;
            if (error instanceof MongoSecurityException) return "CONNECTION_AUTHENTICATION_REJECTED";
            if (error instanceof MongoTimeoutException || error instanceof java.util.concurrent.TimeoutException
                    || error instanceof java.net.http.HttpTimeoutException) return "CONNECTION_TIMEOUT";
            if (error instanceof JedisDataException && error.getMessage() != null
                    && error.getMessage().matches("(?is)^(NOAUTH|WRONGPASS|NOPERM).*")) return "CONNECTION_AUTHENTICATION_REJECTED";
            if (error instanceof JedisConnectionException || error instanceof java.net.ConnectException)
                return "CONNECTION_NETWORK_UNAVAILABLE";
        }
        return "CONNECTION_PROBE_FAILED";
    }

    private static NativeSqlWorkspace.Tabular table(List<String> columns, List<List<String>> rows, int limit) {
        return new NativeSqlWorkspace.Tabular(columns, List.copyOf(rows.subList(0, Math.min(rows.size(), limit))), null, rows.size() > limit);
    }

    private static String segment(String text) {
        return URLEncoder.encode(text, StandardCharsets.UTF_8).replace("+", "%20");
    }

    private static String bounded(String text) {
        return text == null || text.length() <= CELL_LIMIT ? text : text.substring(0, CELL_LIMIT);
    }

    private static String arg(JsonNode request, String field) {
        String value = request.path(field).textValue();
        if (value == null || value.isEmpty() || value.length() > 512 || value.chars().anyMatch(Character::isISOControl))
            throw invalid();
        return value;
    }

    private static void fields(JsonNode request, String... allowed) {
        var names = new HashSet<String>();
        request.fieldNames().forEachRemaining(names::add);
        if (!Set.of(allowed).containsAll(names)) throw invalid();
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("DATA_WORKSPACE_REQUEST_INVALID");
    }
}
