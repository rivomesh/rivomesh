package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import com.mongodb.client.MongoClient;
import io.github.rivomesh.api.AnalyticalCatalog;
import io.github.rivomesh.api.NativeSnapshotProvider.CatalogSelection;
import io.github.rivomesh.api.NativeSnapshotProvider.Login;
import io.github.rivomesh.api.NativeSnapshotProvider.Preview;
import org.bson.Document;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static io.github.rivomesh.api.DataWorkspaceProvider.allowFields;
import static io.github.rivomesh.api.DataWorkspaceProvider.invalidRequest;
import static io.github.rivomesh.api.DataWorkspaceProvider.requiredText;

/** Bounded, read-only MongoDB catalog and query operations. */
public final class MongoWorkspace {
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
            try (var cursor = db.listCollectionNames().authorizedCollections(true).filter(filter).batchSize(64).maxTime(QUERY_MILLIS, TimeUnit.MILLISECONDS)
                    .iterator()) {
                int count = 0;
                while (cursor.hasNext()) {
                    if (++count > 2_000) throw new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_NAMESPACE_TOO_LARGE");
                    String name = cursor.next();
                    if (MongoConnections.applicationCollection(name)) names.add(name);
                }
            }
            return names.stream().limit(scope.limit() + 1L)
                    .map(name -> new AnalyticalCatalog.Item(name, "TABLE", null)).toList();
        }
    }

    public static Preview query(Login login, JsonNode request, int limit) {
        allowFields(request, "operation", "collection", "equals", "projection", "canonical");
        if (limit < 1 || limit > 200) throw invalidRequest();
        try (var client = mongo(login)) {
            var database = client.getDatabase(mongoDatabase(login));
            var rows = new ArrayList<List<String>>();
            String operation = requiredText(request, "operation");
            if ("collections".equals(operation)) {
                if (request.size() != 1) throw invalidRequest();
                try (var cursor = database.listCollectionNames().authorizedCollections(true).batchSize(limit + 1).maxTime(QUERY_MILLIS, TimeUnit.MILLISECONDS).iterator()) {
                    int scanned = 0;
                    while (rows.size() <= limit && cursor.hasNext()) {
                        if (++scanned > 2000) return new Preview(List.of("collection"), List.copyOf(rows), true);
                        String name = cursor.next();
                        if (!name.startsWith("system.") && !name.contains("$")) rows.add(List.of(Preview.clipCell(name)));
                    }
                }
                return table(List.of("collection"), rows, limit);
            }
            if (!"find".equals(operation)) throw invalidRequest();
            String collection = requiredText(request, "collection");
            if (collection.startsWith("system.") || collection.indexOf('$') >= 0) throw invalidRequest();
            Document predicate = new Document();
            if (request.has("equals")) {
                JsonNode filter = request.get("equals");
                if (!filter.isObject() || filter.size() > 16) throw invalidRequest();
                filter.fields().forEachRemaining(entry -> {
                    if (!entry.getKey().matches("[A-Za-z_][A-Za-z0-9_.]{0,127}")) throw invalidRequest();
                    var value = entry.getValue();
                    Object scalar;
                    if (value.isNull()) scalar = null;
                    else if (value.isTextual()) scalar = value.textValue();
                    else if (value.isBoolean()) scalar = value.booleanValue();
                    else if (value.isIntegralNumber() && value.canConvertToLong()) scalar = value.longValue();
                    else if (value.isFloatingPointNumber() && Double.isFinite(value.doubleValue())) scalar = value.doubleValue();
                    else throw invalidRequest();
                    predicate.put(entry.getKey(), scalar);
                });
            }
            if (request.has("canonical") && !request.get("canonical").isBoolean()) throw invalidRequest();
            var format = org.bson.json.JsonWriterSettings.builder()
                    .outputMode(org.bson.json.JsonMode.EXTENDED).build();
            var query = database.getCollection(collection).find(predicate);
            if (request.has("projection")) {
                var fields = request.get("projection");
                if (!fields.isArray() || fields.isEmpty() || fields.size()>64) throw invalidRequest();
                var projection = new Document();
                for (var field : fields) {
                    if (!field.isTextual() || !field.textValue().matches("[A-Za-z_][A-Za-z0-9_]{0,127}")
                            || projection.put(field.textValue(), 1)!=null) throw invalidRequest();
                }
                query.projection(projection);
            }
            int chars = 0;
            boolean truncated = false;
            try (var cursor = query.sort(new Document("_id", 1))
                    .limit(limit + 1).batchSize(1).maxTime(QUERY_MILLIS, TimeUnit.MILLISECONDS).iterator()) {
                while (rows.size() < limit && cursor.hasNext()) {
                    var document = cursor.next();
                    String value = request.path("canonical").asBoolean() ? document.toJson(format) : document.toJson();
                    String display = Preview.clipCell(value);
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
}
