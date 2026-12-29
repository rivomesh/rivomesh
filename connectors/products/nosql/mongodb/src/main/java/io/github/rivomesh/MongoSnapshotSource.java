package io.github.rivomesh;

import com.mongodb.ClientSessionOptions;
import com.mongodb.MongoException;
import com.mongodb.ReadPreference;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.MongoConnections;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;
import org.bson.BsonBoolean;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonTimestamp;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.json.JsonMode;
import org.bson.json.JsonWriterSettings;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

/** Point-in-time read of each selected MongoDB collection, preserving BSON in canonical Extended JSON. */
public final class MongoSnapshotSource implements SourceAdapter {
    public static final String TYPE = "MONGODB";
    static final JsonWriterSettings BSON_JSON = JsonWriterSettings.builder().outputMode(JsonMode.EXTENDED).build();
    private static final int MAX_BATCH_BYTES = 2 * 1024 * 1024;
    private static final int MAX_DOCUMENT_BYTES = 1024 * 1024;
    public record Settings(String clusterId, String endpoint, String username, String password,
                           List<String> databases, Map<String, List<String>> selectedCollections,
                           boolean singlePrimary, boolean streaming, int maximumTransactionRows) {
        @Override public String toString() { return "MongoDB source " + clusterId; }
    }

    private final Settings settings;
    private final List<String> selectedCollections;
    private final String database;
    private final SourcePosition identity;
    private final Map<String, String> collectionIds;
    private final MongoClient control;
    private final String generation;
    private final boolean streaming;
    private BsonTimestamp snapshotCut;

    public static void validate(Settings settings) {
        if (settings.endpoint == null || settings.clusterId == null
                || !settings.clusterId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}") || !settings.singlePrimary)
            throw new IllegalArgumentException("MONGODB_SOURCE_CONFIGURATION_INVALID");
        String database = MongoConnections.address(settings.endpoint).getDatabase();
        if (!settings.databases.equals(List.of(database)) || Set.of("admin", "config", "local").contains(database)
                || settings.selectedCollections.getOrDefault(database, List.of()).isEmpty()
                || !settings.selectedCollections.get(database).stream().allMatch(MongoConnections::applicationCollection))
            throw new IllegalArgumentException("MONGODB_SOURCE_EXPLICIT_COLLECTIONS_REQUIRED");
    }

    private final boolean original;
    public MongoSnapshotSource(Settings settings,String generation) throws SyncFailure { this(settings,generation,false); }
    MongoSnapshotSource(Settings settings,String generation,boolean original) throws SyncFailure {
        this.original=original;
        this.settings = settings;
        this.generation = generation;
        streaming = settings.streaming;
        database = MongoConnections.address(settings.endpoint).getDatabase();
        selectedCollections = List.copyOf(settings.selectedCollections.get(database));
        control = open();
        try {
            var observed = observe(db(control));
            identity = observed.position();
            collectionIds = observed.collections();
        } catch (RuntimeException failure) {
            control.close();
            if (failure instanceof MongoException mongo) throw MongoChangeStream.classified(mongo);
            throw failure;
        }
    }

    private MongoClient open() {
        return MongoConnections.open(settings.endpoint, settings.username, settings.password, 45_000);
    }

    private MongoDatabase db(MongoClient client) {
        return client.getDatabase(database).withReadPreference(ReadPreference.primary());
    }

    private record Observation(SourcePosition position, Map<String, String> collections) {}

    private Observation observe(MongoDatabase db) {
        var hello = db.runCommand(new Document("hello", 1));
        String replicaSet = hello.getString("setName");
        if (replicaSet == null || replicaSet.isBlank() || hello.get("logicalSessionTimeoutMinutes") == null
                || !(hello.get("maxWireVersion") instanceof Number wire) || wire.intValue() < 13)
            throw new IllegalStateException("MONGODB_SOURCE_REPLICA_SET_REQUIRED");
        if (streaming) {
            if (wire.intValue() != 25)
                throw new IllegalStateException("MONGODB_CDC_REPLICA_SET_8_REQUIRED");
            if (!hello.getBoolean("isWritablePrimary", false))
                throw new IllegalStateException("MONGODB_CDC_PRIMARY_UNAVAILABLE");
        }
        var collections = new TreeMap<String, String>();
        for (String name : selectedCollections) collections.put(name, uuid(db, name));
        var position = new SourcePosition(ConnectorProtocol.SOURCE_POSITION.version(), TYPE, settings.clusterId,
                Map.of("database", database, "replicaSet", replicaSet,
                        "collections", Codec.sha256(Codec.encode(collections)), "mode", streaming ? "change-stream-v1" : "snapshot"));
        return new Observation(position, Map.copyOf(collections));
    }

    private String uuid(MongoDatabase db, String name) {
        var item = db.listCollections(BsonDocument.class).filter(Filters.eq("name", name))
                .maxTime(10, TimeUnit.SECONDS).first();
        if (item == null || !"collection".equals(item.getString("type").getValue()) || !item.containsKey("info")
                || !item.getDocument("info").containsKey("uuid"))
            throw new IllegalStateException("MONGODB_SOURCE_COLLECTION_UNAVAILABLE");
        if (original && !java.util.Set.of("changeStreamPreAndPostImages").containsAll(
                item.getDocument("options",new BsonDocument()).keySet()))
            throw new IllegalStateException("MONGODB_NATIVE_OPTIONS_UNSUPPORTED");
        if (streaming && !item.getDocument("options", new BsonDocument())
                .getDocument("changeStreamPreAndPostImages", new BsonDocument())
                .getBoolean("enabled", BsonBoolean.FALSE).getValue())
            throw new IllegalStateException("MONGODB_CDC_IMAGES_REQUIRED");
        return item.getDocument("info").getBinary("uuid").toString();
    }

    private TableSchema table(String name) {
        var table = new TableSchema();
        table.database = database;
        table.name = name;
        table.sourceEngine = TYPE;
        table.id = tableId(name, collectionIds.get(name));
        var key = new TableSchema.Column();
        key.name = "document_key";
        key.type = TableSchema.Type.STRING;
        key.sourceType = "MongoDB _id SHA-256";
        key.length = 64;
        key.nullable = false;
        var document = new TableSchema.Column();
        document.name = "document";
        document.type = TableSchema.Type.STRING;
        document.sourceType = "Canonical Extended JSON";
        document.nullable = false;
        table.columns.addAll(List.of(key, document));
        table.primaryKey.add(key.name);
        var indexes=original?io.github.rivomesh.cdc.MongoNativeDocument.indexes(db(control).getCollection(name,BsonDocument.class)):List.<String>of();
        if (!indexes.isEmpty()) table.properties.put("mongodb.indexes",Codec.encode(indexes));
        table.validate();
        return table;
    }

    private String tableId(String name, String uuid) {
        return Codec.sha256(settings.clusterId + "\n" + database + "\n" + name + "\n" + uuid);
    }

    @Override public String type() { return TYPE; }

    @Override public List<TableSchema> discover() throws SyncFailure {
        try {
            var db = db(control);
            if (!identity.equals(observe(db).position())) throw changed();
            return selectedCollections.stream().map(this::table).toList();
        } catch (MongoException failure) {
            throw MongoChangeStream.classified(failure);
        }
    }

    @Override public Snapshot snapshot(TableSchema expected) throws SyncFailure {
        var client = open();
        try {
            var db = db(client);
            if (!database.equals(expected.database) || !selectedCollections.contains(expected.name)
                    || !identity.equals(observe(db).position()) || !Objects.equals(expected.id, table(expected.name).id))
                throw changed();
            var session = client.startSession(ClientSessionOptions.builder().snapshot(true).build());
            try {
                SourcePosition baseline = identity;
                if (streaming) {
                    if (snapshotCut == null) throw new IllegalStateException("MONGODB_CDC_BASELINE_REQUIRED");
                    session.setSnapshotTimestamp(snapshotCut);
                    baseline = MongoChangeStream.position(identity, snapshotCut, snapshotCut, null);
                }
                var cut = baseline;
                var cursor = db.getCollection(expected.name, BsonDocument.class).find(session)
                        .batchSize(16).maxTime(45, TimeUnit.SECONDS).iterator();
                return new Snapshot() {
                    private List<Cell> pending;
                    private int pendingBytes;

                    @Override public SourcePosition baseline() { return cut; }
                    @Override public List<List<Cell>> next(int maximumRows) throws SyncFailure {
                        try { return batch(maximumRows); }
                        catch (MongoException failure) { throw MongoChangeStream.classified(failure); }
                    }
                    private List<List<Cell>> batch(int maximumRows) {
                        var part = new ArrayList<List<Cell>>();
                        int bytes = 0;
                        while (part.size() < maximumRows) {
                            if (pending == null) {
                                if (!cursor.hasNext()) {
                                    if (!identity.equals(observe(db).position())) throw changed();
                                    break;
                                }
                                var data = cursor.next();
                                pending = row(data,original);
                                pendingBytes = pending.getLast().value.getBytes(StandardCharsets.UTF_8).length;
                            }
                            if (bytes + pendingBytes > MAX_BATCH_BYTES) break;
                            part.add(pending);
                            bytes += pendingBytes;
                            pending = null;
                        }
                        return part;
                    }
                    @Override public void close() { try (client; session; cursor) { /* Close in reverse acquisition order. */ } }
                };
            } catch (RuntimeException failure) {
                session.close();
                throw failure;
            }
        } catch (RuntimeException failure) {
            client.close();
            if (failure instanceof MongoException mongo) throw MongoChangeStream.classified(mongo);
            throw failure;
        }
    }

    public static String documentKey(BsonValue id) {
        if (id == null) throw new IllegalStateException("MONGODB_SOURCE_DOCUMENT_ID_REQUIRED");
        return Codec.sha256(new BsonDocument("_id", id).toJson(BSON_JSON));
    }

    static List<Cell> row(BsonDocument data) { return row(data,false); }
    static List<Cell> row(BsonDocument data,boolean original) {
        String key = documentKey(data.get("_id"));
        String encoded = data.toJson(BSON_JSON);
        if(original) encoded=io.github.rivomesh.cdc.MongoNativeDocument.encode(data,encoded);
        if (encoded.getBytes(StandardCharsets.UTF_8).length > MAX_DOCUMENT_BYTES)
            throw new IllegalStateException("MONGODB_SOURCE_DOCUMENT_TOO_LARGE");
        return List.of(Cell.value(key), Cell.value(encoded));
    }

    @Override public SourcePosition position() throws SyncFailure {
        try {
            var db = db(control);
            if (!identity.equals(observe(db).position())) throw changed();
            if (!streaming) return identity;
            try (var session = control.startSession(ClientSessionOptions.builder().snapshot(true).build())) {
                db.getCollection(selectedCollections.getFirst(), BsonDocument.class)
                        .find(session).projection(new BsonDocument("_id", new BsonInt32(1)))
                        .limit(1).maxTime(10, TimeUnit.SECONDS).first();
                BsonTimestamp cut = session.getSnapshotTimestamp();
                if (cut == null) throw new IllegalStateException("MONGODB_CDC_SNAPSHOT_TIMESTAMP_REQUIRED");
                return MongoChangeStream.position(identity, cut, cut, null);
            }
        } catch (MongoException failure) {
            throw MongoChangeStream.classified(failure);
        }
    }

    @Override public boolean covers(SourcePosition captured, SourcePosition required) {
        if (!streaming) return identity.equals(captured) && identity.equals(required);
        var current = MongoChangeStream.decode(identity, captured);
        var previous = MongoChangeStream.decode(identity, required);
        return current.cut().equals(previous.cut()) && current.time().compareTo(previous.time()) >= 0;
    }

    @Override public void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws SyncFailure {
        try {
            if (!identity.equals(observe(db(control)).position())) throw changed();
            if (captured != null) {
                if (!covers(captured, captured) || dependencies.stream().anyMatch(value -> !covers(captured, value))) throw changed();
            } else if (!dependencies.isEmpty()) throw changed();
        } catch (MongoException failure) {
            throw MongoChangeStream.classified(failure);
        }
    }

    @Override public void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws SyncFailure {
        validateFailover(captured, dependencies);
    }

    @Override public void requireSeparateDatabase(String driver, String url, String user, String password) {
        // This source accepts PostgreSQL destinations and external journals only through JDBC.
    }

    @Override public Stream stream(SourcePosition captured, Receiver receiver) throws SyncFailure {
        if (!streaming) throw new UnsupportedOperationException("MONGODB_SOURCE_SNAPSHOT_ONLY");
        var start = MongoChangeStream.decode(identity, captured);
        snapshotCut = start.cut();
        var client = open();
        try {
            var db = db(client);
            if (!identity.equals(observe(db).position())) throw changed();
            return new MongoChangeStream(identity, generation, client, db, collectionIds, this::tableId,
                    start, settings.maximumTransactionRows, receiver,original);
        } catch (RuntimeException failure) {
            client.close();
            if (failure instanceof MongoException mongo) throw MongoChangeStream.classified(mongo);
            throw failure;
        }
    }

    @Override
    public DraftReadAccess draftReadAccess() {
        return streaming ? DraftReadAccess.VERIFY_BEFORE_PROJECTION : DraftReadAccess.PERMISSIONS;
    }

    @Override
    public void checkReadAccess() throws SyncFailure {
        checkChangeStream();
    }

    public void checkChangeStream() throws SyncFailure {
        if (!streaming) return;
        var start = MongoChangeStream.decode(identity, position());
        try (var client = open();
             var cursor = MongoChangeStream.open(db(client), selectedCollections, start)) {
            if (cursor.getServerCursor() == null) throw changed();
        } catch (MongoException failure) {
            throw MongoChangeStream.classified(failure);
        }
    }

    @Override public boolean includes(SourcePosition position, String transactionId) {
        if (!streaming || !transactionId.matches("mongo:[0-9]{1,20}:[0-9a-f]{64}")) return false;
        var stored = MongoChangeStream.decode(identity, position);
        var time = new BsonTimestamp(Long.parseUnsignedLong(transactionId.split(":", 3)[1]));
        return stored.time().compareTo(time) >= 0;
    }
    @Override public void close() { control.close(); }

    private static IllegalStateException changed() { return new IllegalStateException("MONGODB_SOURCE_IDENTITY_CHANGED"); }
}
