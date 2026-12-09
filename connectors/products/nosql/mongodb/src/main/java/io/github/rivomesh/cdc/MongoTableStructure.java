package io.github.rivomesh.cdc;

import com.mongodb.client.model.Filters;
import io.github.rivomesh.api.NativeSnapshotProvider.Login;
import org.bson.BsonDocument;

import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;

/** Native collection metadata behind the task structure view. */
public final class MongoTableStructure {
    private MongoTableStructure() {}

    public static List<String> tables(Login login, String namespace, List<String> selected, String excluded,
                                      String after, int limit) {
        try (var client = MongoConnections.open(login.endpoint(), login.username(), login.credential(), 10_000)) {
            var names = new TreeSet<String>();
            var filter = excluded == null ? Filters.in("name", selected) : Filters.ne("name", excluded);
            try (var cursor = client.getDatabase(namespace).listCollections(BsonDocument.class).filter(filter)
                    .maxTime(5, TimeUnit.SECONDS).iterator()) {
                while (cursor.hasNext()) {
                    var entry = cursor.next();
                    String name = entry.getString("name").getValue();
                    if ("collection".equals(entry.getString("type").getValue())
                            && MongoConnections.applicationCollection(name)
                            && (after == null || name.compareTo(after) > 0)) names.add(name);
                    if (names.size() > limit) names.pollLast();
                }
            }
            return List.copyOf(names);
        }
    }

    public static Map<String, Object> describe(Login login, String namespace, String table, String excluded) {
        if (table.equals(excluded)) throw new IllegalArgumentException("STRUCTURE_TABLE_NOT_VISIBLE");
        try (var client = MongoConnections.open(login.endpoint(), login.username(), login.credential(), 10_000)) {
            var item = client.getDatabase(namespace).listCollections(BsonDocument.class)
                    .filter(Filters.eq("name", table)).maxTime(5, TimeUnit.SECONDS).first();
            if (item == null || !"collection".equals(item.getString("type").getValue()))
                throw new IllegalArgumentException("STRUCTURE_TABLE_NOT_VISIBLE");
            return Map.of("name", table, "type", "COLLECTION",
                    "columns", excluded == null ? List.of(Map.of("name", "_id", "type", "BSON", "nullable", "NO"))
                            : List.of(Map.of("name", "_id", "type", "BSON String", "nullable", "NO"),
                                    Map.of("name", "row", "type", "BSON Document", "nullable", "NO")),
                    "primaryKeys", List.of(), "foreignKeys", List.of(), "constraints", List.of(), "indexes", List.of(),
                    "unavailable", List.of("columns", "primaryKeys", "foreignKeys", "constraints", "indexes"));
        }
    }
}
