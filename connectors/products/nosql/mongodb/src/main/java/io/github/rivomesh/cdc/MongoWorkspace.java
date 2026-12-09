package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import com.mongodb.client.MongoClient;
import io.github.rivomesh.api.AnalyticalCatalog;
import io.github.rivomesh.api.NativeSnapshotProvider.CatalogSelection;
import io.github.rivomesh.api.NativeSnapshotProvider.Login;
import io.github.rivomesh.api.NativeSnapshotProvider.Preview;
import org.bson.Document;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/** Bounded, read-only MongoDB catalog and query operations. */
public final class MongoWorkspace {
    private static final int CELL_LIMIT = 8_192;
    private static final int RESPONSE_LIMIT = 262_144;
    private static final int QUERY_MILLIS = 5_000;

    private MongoWorkspace() {}

    public static void probe(Login login) {
        try (var client = mongo(login)) {
            client.getDatabase(mongoDatabase(login)).runCommand(new Document("ping", 1));
        }
    }

    private static String mongoDatabase(Login login) {
        return MongoConnections.address(login.endpoint()).getDatabase();
    }

    private static MongoClient mongo(Login login) {
        if (!login.username().isEmpty() && login.credential() == null)
            throw new AnalyticalCatalog.Conflict("CONNECTION_AUTHENTICATION_REJECTED");
        return MongoConnections.open(login.endpoint(), login.username(), login.credential(), QUERY_MILLIS);
    }

    public static List<AnalyticalCatalog.Item> catalog(Login login,
            CatalogSelection scope) {
        String database = mongoDatabase(login);
        if (scope.catalog() != null && !database.equals(scope.catalog()))
            throw new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_SCOPE_NOT_VISIBLE");
        try (var client = mongo(login)) {
            var db = client.getDatabase(database);
            if (scope.catalog() == null) {
                db.runCommand(new Document("ping", 1));
                return scope.after() == null || database.compareTo(scope.after()) > 0
                        ? List.of(new AnalyticalCatalog.Item(database, null, null)) : List.of();
            }
            var filter = new Document("type", "collection");
            if (scope.after() != null) filter.append("name", new Document("$gt", scope.after()));
            var names = new java.util.TreeSet<String>();
            try (var cursor = db.listCollections().filter(filter).batchSize(64).maxTime(QUERY_MILLIS, TimeUnit.MILLISECONDS)
                    .iterator()) {
                int count = 0;
                while (cursor.hasNext()) {
                    if (++count > 2_000) throw new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_NAMESPACE_TOO_LARGE");
                    String name = cursor.next().getString("name");
                    if (MongoConnections.applicationCollection(name)) names.add(name);
                }
            }
            return names.stream().limit(scope.limit() + 1L)
                    .map(name -> new AnalyticalCatalog.Item(name, "TABLE", null)).toList();
        }
    }

    public static Preview query(Login login, JsonNode request, int limit) {
        fields(request, "operation", "collection", "equals");
        try (var client = mongo(login)) {
            var database = client.getDatabase(mongoDatabase(login));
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
                    if (chars > RESPONSE_LIMIT) return new Preview(List.of("document"), List.copyOf(rows), true);
                    truncated |= !value.equals(display);
                    rows.add(List.of(display));
                }
                truncated |= cursor.hasNext();
            }
            return new Preview(List.of("document"), List.copyOf(rows), truncated);
        }
    }

    private static Preview table(List<String> columns, List<List<String>> rows, int limit) {
        return new Preview(columns, List.copyOf(rows.subList(0, Math.min(rows.size(), limit))), rows.size() > limit);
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
