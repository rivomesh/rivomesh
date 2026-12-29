package io.github.rivomesh.cdc;

import com.mongodb.MongoException;
import com.mongodb.MongoSecurityException;
import com.mongodb.MongoSocketException;
import com.mongodb.MongoTimeoutException;
import com.mongodb.ReadConcern;
import com.mongodb.ReadPreference;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;
import io.github.rivomesh.api.StatefulTargetProvider.Authority;
import io.github.rivomesh.api.StatefulTargetProvider.Settings;
import io.github.rivomesh.SyncFailure;
import org.bson.*;

import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.TimeUnit;

/** Majority-committed BSON documents, receipts and epoch fences in the same MongoDB transaction. */
public final class MongoTransactionalSink implements SinkAdapter {
    private static final String ROOT = "checkpoint";
    private static final String OWNER = "RivoMesh MongoDB target ";
    private static final int MAX_TRANSACTION_BYTES = 16 * 1024 * 1024;
    private static final int MAX_DOCUMENT_BYTES = 1024 * 1024;
    private static final TransactionOptions TRANSACTION = options(ReadConcern.SNAPSHOT);
    private static final TransactionOptions CREATE = options(ReadConcern.LOCAL);

    private final Settings settings;
    private final String binding;
    private final Authority authority;
    private final boolean allowBootstrap;
    private final MongoClient client;
    private final MongoDatabase database;
    private final MongoCollection<BsonDocument> metadata;
    private final Map<String, Layout> layouts = new HashMap<>();
    private BsonBinary rootUuid;
    private long activeEpoch = -1;

    private record Layout(TableSchema schema, BsonBinary uuid) {}
    @FunctionalInterface private interface Work<T> { T run(ClientSession session) throws Exception; }

    MongoTransactionalSink(Settings settings, Authority authority, boolean allowBootstrap) {
        this.settings = settings;
        this.authority = authority;
        this.allowBootstrap = allowBootstrap;
        binding = Codec.sha256(Codec.encode(List.of(authority.pipelineId(), settings.subscriptionId(), settings.generation(), settings.fingerprint())));
        client = open(settings);
        database = database(client, settings);
        metadata = collection(settings.metadataNamespace());
    }

    private static TransactionOptions options(ReadConcern concern) {
        return TransactionOptions.builder().readConcern(concern).readPreference(ReadPreference.primary())
                .writeConcern(WriteConcern.MAJORITY).maxCommitTime(10L, TimeUnit.SECONDS).build();
    }

    public static void validateEndpoint(String endpoint) {
        String database = MongoConnections.address(endpoint).getDatabase();
        if (!database.matches("[A-Za-z_][A-Za-z0-9_-]{0,62}") || Set.of("admin", "config", "local").contains(database))
            throw new IllegalArgumentException("MONGODB_TARGET_DATABASE_UNSUPPORTED");
    }

    public static void validateTable(Settings settings, TableSchema table) {
        MongoSinkRows.validate(table, settings.metadataNamespace());
    }

    private static MongoClient open(Settings settings) {
        return MongoConnections.open(settings.login().endpoint(), settings.login().username(), settings.login().credential(), 20_000);
    }

    private static MongoDatabase database(MongoClient client, Settings settings) {
        return client.getDatabase(MongoConnections.address(settings.login().endpoint()).getDatabase())
                .withReadPreference(ReadPreference.primary()).withReadConcern(ReadConcern.MAJORITY)
                .withWriteConcern(WriteConcern.MAJORITY);
    }

    public static String check(Settings settings) throws SyncFailure {
        try (var client = open(settings)) {
            var db = database(client, settings);
            requirePrimary(db);
            db.listCollections(BsonDocument.class).filter(Filters.eq("name", settings.metadataNamespace()))
                    .maxTime(5, TimeUnit.SECONDS).first();
            return "MongoDB 8.0 replica set";
        } catch (MongoException failure) {
            throw classified(failure);
        }
    }

    private static void requirePrimary(MongoDatabase db) {
        var hello = db.runCommand(new BsonDocument("hello", new BsonInt32(1)), BsonDocument.class);
        if (hello.getString("setName", new BsonString("")).getValue().isEmpty()
                || hello.getInt32("maxWireVersion", new BsonInt32(0)).getValue() != 25
                || hello.get("logicalSessionTimeoutMinutes") == null)
            throw invalid("MONGODB_TARGET_REPLICA_SET_8_REQUIRED");
        if (!hello.getBoolean("isWritablePrimary", BsonBoolean.FALSE).getValue())
            throw invalid("MONGODB_TARGET_PRIMARY_REQUIRED");
    }

    @Override public String id() { return settings.subscriptionId(); }
    @Override public boolean includes(TableSchema table) { return settings.mappings().containsKey(table.database); }
    @Override public Consistency consistency() { return Consistency.TRANSACTIONAL; }

    @Override public Checkpoint activate(long epoch) throws Exception {
        if (activeEpoch == epoch) {
            var current = checkpoint();
            if (current.epoch != epoch) throw authority.fenced();
            return current;
        }
        authority.check(epoch);
        if (rootUuid == null) openRoot(epoch);
        var state = transaction(TRANSACTION, session -> {
            verifyUuid(session, settings.metadataNamespace(), rootUuid);
            var root = requireRoot(metadata.find(session, Filters.eq("_id", ROOT)).first());
            long current = number(root, "epoch");
            if (current > epoch) throw authority.fenced();
            if (current < epoch)
                metadata.updateOne(session, Filters.eq("_id", ROOT), Updates.set("epoch", epoch));
            var cp = checkpoint(root);
            cp.epoch = epoch;
            return cp;
        });
        activeEpoch = epoch;
        return state;
    }

    private void openRoot(long epoch) throws Exception {
        try {
            requirePrimary(database);
            String retained = authority.progress();
            var current = physical(settings.metadataNamespace());
            if (current == null) {
                if (retained != null || !allowBootstrap) throw invalid("MONGODB_TARGET_RECEIPT_MISSING");
                transaction(CREATE, session -> {
                    create(session, settings.metadataNamespace(), OWNER + binding, List.of("_id"));
                    metadata.insertOne(session, text("_id", ROOT).append("binding", new BsonString(binding))
                            .append("epoch", new BsonInt64(epoch)).append("sequence", new BsonInt64(0))
                            .append("guard", new BsonInt64(0)));
                    return null;
                });
                current = physical(settings.metadataNamespace());
            }
            var uuid = requirePhysical(current, OWNER + binding);
            requireRoot(metadata.find(Filters.eq("_id", ROOT)).first());
            String origin = "MONGODB_TARGET_V1:" + Base64.getEncoder().encodeToString(uuid.getData());
            if (retained != null && !retained.equals(origin)) throw invalid("MONGODB_TARGET_COLLECTION_REPLACED");
            authority.identity(epoch, origin);
            if (retained == null) authority.progress(epoch, null, origin);
            rootUuid = uuid;
        } catch (MongoException failure) {
            throw classified(failure);
        }
    }

    @Override public Checkpoint checkpoint() throws Exception {
        return transaction(TRANSACTION, session -> {
            verifyUuid(session, settings.metadataNamespace(), rootUuid);
            return checkpoint(requireRoot(metadata.find(session, Filters.eq("_id", ROOT)).first()));
        });
    }

    private static Checkpoint checkpoint(BsonDocument root) {
        var state = new Checkpoint();
        state.epoch = number(root, "epoch");
        state.sequence = number(root, "sequence");
        if (state.sequence > 0) {
            state.transactionId = string(root, "transaction");
            state.transactionHash = string(root, "hash");
        }
        return state;
    }

    @Override public void prepare(long epoch, TableSchema schema) throws Exception {
        validateTable(settings, schema);
        String id = "layout:" + schema.id;
        String hash = Codec.sha256(Codec.encode(schema));
        var layout = fenced(epoch, CREATE, root -> {
            var info = metadata.find(root, Filters.eq("_id", id)).first();
            if (info != null) {
                if (!hash.equals(string(info, "schema")) || !schema.name.equals(string(info, "name")))
                    throw invalid("MONGODB_TARGET_SCHEMA_CHANGED");
                return info;
            }
            if (physical(schema.name) != null) throw invalid("MONGODB_TARGET_COLLECTION_IN_USE");
            String tag = OWNER + UUID.randomUUID();
            boolean nativeBson=MongoNativeDocument.matches(schema);
            create(root, schema.name, tag, nativeBson?List.of("_id"):List.of("_id","row"));
            if (nativeBson && schema.properties.containsKey("mongodb.indexes")) {
                var indexes=new BsonArray();
                for (var item:BsonArray.parse(schema.properties.get("mongodb.indexes")))
                    indexes.add(BsonDocument.parse(item.asString().getValue()));
                database.runCommand(root,text("createIndexes",schema.name).append("indexes",indexes),BsonDocument.class);
            }
            var record = text("_id", id).append("schema", new BsonString(hash))
                    .append("name", new BsonString(schema.name)).append("tag", new BsonString(tag));
            metadata.insertOne(root, record);
            return record;
        });
        BsonBinary uuid;
        try {
            uuid = requirePhysical(physical(schema.name), string(layout, "tag"));
        } catch (MongoException failure) {
            throw classified(failure);
        }
        if (MongoNativeDocument.matches(schema) && !Codec.encode(MongoNativeDocument.indexes(collection(schema.name)))
                .equals(schema.properties.getOrDefault("mongodb.indexes","[]"))) throw invalid("MONGODB_TARGET_INDEX_CHANGED");
        if (layout.containsKey("uuid") && !uuid.equals(layout.get("uuid")))
            throw invalid("MONGODB_TARGET_COLLECTION_REPLACED");
        fenced(epoch, TRANSACTION, session -> {
            verifyUuid(session, schema.name, uuid);
            var receipt = metadata.find(session, Filters.eq("_id", id)).first();
            if (!Objects.equals(receipt, layout)) throw invalid("MONGODB_TARGET_SCHEMA_CHANGED");
            if (!layout.containsKey("uuid"))
                metadata.updateOne(session, Filters.eq("_id", id), Updates.set("uuid", uuid));
            return null;
        });
        layouts.put(schema.id, new Layout(schema, uuid));
    }

    @Override public SnapshotCheckpoint beginSnapshot(long epoch, TableSchema table, Journal.SnapshotState manifest) throws Exception {
        requireManifest(table, manifest);
        return fenced(epoch, TRANSACTION, session -> {
            verifyUuid(session, table.name, layout(table.id).uuid());
            var record = snapshot(session, table);
            if (record == null) {
                if (collection(table.name).find(session).projection(new BsonDocument("_id", new BsonInt32(1)))
                        .limit(1).first() != null)
                    throw invalid("MONGODB_TARGET_COLLECTION_IN_USE");
                record = text("_id", snapshotKey(table)).append("snapshot", new BsonString(manifest.snapshotId))
                        .append("state", new BsonString("BUILDING")).append("nextPart", new BsonInt64(0))
                        .append("rows", new BsonInt64(0));
                metadata.insertOne(session, record);
            }
            return state(record, manifest.snapshotId);
        });
    }

    @Override public void snapshotPart(long epoch, TableSchema table, String snapshotId, Journal.SnapshotPart part) throws Exception {
        if (part == null || part.part < 0 || part.rows == null || part.rows.isEmpty())
            throw invalid("MONGODB_TARGET_SNAPSHOT_PART_INVALID");
        String payload = Codec.encode(part.rows);
        limit(payload, MAX_TRANSACTION_BYTES);
        String hash = Codec.sha256(payload);
        fenced(epoch, TRANSACTION, session -> {
            var receipt = snapshot(session, table);
            var state = state(receipt, snapshotId);
            if (part.part == state.nextPart - 1) {
                if (!hash.equals(string(receipt, "lastHash"))) throw invalid("MONGODB_TARGET_SNAPSHOT_PART_CHANGED");
                return null;
            }
            if (!"BUILDING".equals(state.state) || part.part != state.nextPart)
                throw invalid("MONGODB_TARGET_SNAPSHOT_PART_INVALID");
            verifyUuid(session, table.name, layout(table.id).uuid());
            var documents = new ArrayList<BsonDocument>();
            for (var row : part.rows) {
                limit(Codec.encode(row), MAX_DOCUMENT_BYTES);
                documents.add(MongoSinkRows.document(authority, table, row, null));
            }
            collection(table.name).insertMany(session, documents);
            metadata.updateOne(session, Filters.eq("_id", snapshotKey(table)), Updates.combine(
                    Updates.inc("nextPart", 1L), Updates.inc("rows", (long) documents.size()), Updates.set("lastHash", hash)));
            return null;
        });
    }

    @Override public void finishSnapshot(long epoch, TableSchema table, Journal.SnapshotState manifest) throws Exception {
        requireManifest(table, manifest);
        fenced(epoch, TRANSACTION, session -> {
            verifyUuid(session, table.name, layout(table.id).uuid());
            var state = state(snapshot(session, table), manifest.snapshotId);
            if (state.nextPart != manifest.nextPart || state.rows != manifest.rows)
                throw invalid("MONGODB_TARGET_SNAPSHOT_MANIFEST_INVALID");
            if (!"COMPLETE".equals(state.state))
                metadata.updateOne(session, Filters.eq("_id", snapshotKey(table)), Updates.set("state", "COMPLETE"));
            return null;
        });
    }

    @Override public void apply(long epoch, long sequence, SourceTransaction source) throws Exception {
        source.validate();
        if (!settings.generation().equals(source.streamGeneration)) throw invalid("MONGODB_TARGET_GENERATION_CHANGED");
        if (sequence < 1 || source.kind != SourceTransaction.Kind.DATA && source.kind != SourceTransaction.Kind.BARRIER)
            throw invalid("MONGODB_TARGET_CHANGE_UNSUPPORTED");
        String payload = Codec.encode(source);
        limit(payload, MAX_TRANSACTION_BYTES);
        String hash = Codec.sha256(payload);
        fenced(epoch, TRANSACTION, session -> {
            var cp = checkpoint(requireRoot(metadata.find(session, Filters.eq("_id", ROOT)).first()));
            if (cp.sequence == sequence) {
                cp.requireTransaction(sequence, source);
                return null;
            }
            if (sequence != Math.addExact(cp.sequence, 1)) throw invalid("MONGODB_TARGET_SEQUENCE_GAP");
            var verified = new HashSet<String>();
            for (var change : source.changes) {
                if (change.operation == Change.Operation.BARRIER) continue;
                var layout = layout(change.tableId);
                var table = layout.schema();
                if (change.schemaVersion != table.version) throw invalid("MONGODB_TARGET_SCHEMA_CHANGED");
                if (verified.add(table.id)) {
                    verifyUuid(session, table.name, layout.uuid());
                    var receipt = snapshot(session, table);
                    if (receipt == null || !"COMPLETE".equals(string(receipt, "state")))
                        throw invalid("MONGODB_TARGET_SNAPSHOT_INCOMPLETE");
                }
                applyChange(session, table, change);
            }
            metadata.updateOne(session, Filters.eq("_id", ROOT), Updates.combine(Updates.set("sequence", sequence),
                    Updates.set("transaction", source.id), Updates.set("hash", hash)));
            return null;
        });
    }

    private void applyChange(ClientSession session, TableSchema table, Change change) {
        var rows = collection(table.name);
        if (change.after != null) limit(Codec.encode(change.after), MAX_DOCUMENT_BYTES);
        if (MongoNativeDocument.matches(table)) {
            if (change.operation==Change.Operation.INSERT) {
                rows.insertOne(session,MongoNativeDocument.read(change.after));
                return;
            }
            var id=MongoNativeDocument.read(change.before).get("_id");
            var filter=Filters.eq("_id",id);
            if (change.operation==Change.Operation.DELETE) {
                if (rows.deleteOne(session,filter).getDeletedCount()!=1) throw invalid("MONGODB_TARGET_ROW_MISSING");
            } else if (change.operation==Change.Operation.UPDATE) {
                var next=MongoNativeDocument.read(change.after);
                if (!id.equals(next.get("_id")) || rows.replaceOne(session,filter,next).getMatchedCount()!=1)
                    throw invalid("MONGODB_TARGET_ROW_MISSING");
            } else throw invalid("MONGODB_TARGET_CHANGE_UNSUPPORTED");
            return;
        }
        switch (change.operation) {
            case INSERT -> rows.insertOne(session, MongoSinkRows.document(authority, table, change.after, null));
            case DELETE -> {
                String before = MongoSinkRows.key(authority, table, change.before);
                if (rows.deleteOne(session, Filters.eq("_id", before)).getDeletedCount() != 1)
                    throw invalid("MONGODB_TARGET_ROW_MISSING");
            }
            case UPDATE -> {
                String before = MongoSinkRows.key(authority, table, change.before);
                var key = Filters.eq("_id", before);
                var current = rows.find(session, key).first();
                if (current == null) throw invalid("MONGODB_TARGET_ROW_MISSING");
                var after = MongoSinkRows.document(authority, table, change.after, current.getDocument("row"));
                if (before.equals(string(after, "_id"))) {
                    if (rows.replaceOne(session, key, after).getMatchedCount() != 1)
                        throw invalid("MONGODB_TARGET_ROW_MISSING");
                } else {
                    if (rows.deleteOne(session, key).getDeletedCount() != 1)
                        throw invalid("MONGODB_TARGET_ROW_MISSING");
                    rows.insertOne(session, after);
                }
            }
            default -> throw invalid("MONGODB_TARGET_CHANGE_UNSUPPORTED");
        }
    }

    private BsonDocument physical(String name) {
        return database.listCollections(BsonDocument.class).filter(Filters.eq("name", name))
                .maxTime(5, TimeUnit.SECONDS).first();
    }

    private static BsonBinary requirePhysical(BsonDocument collection, String tag) {
        if (collection == null || !"collection".equals(string(collection, "type"))
                || !tag.equals(collection.getDocument("options", new BsonDocument())
                        .getDocument("validator", new BsonDocument()).getDocument("$jsonSchema", new BsonDocument())
                        .getString("title", new BsonString("")).getValue()))
            throw invalid("MONGODB_TARGET_COLLECTION_IN_USE");
        return collection.getDocument("info").getBinary("uuid");
    }

    private void create(ClientSession session, String name, String tag, List<String> required) {
        var schema = text("bsonType", "object").append("title", new BsonString(tag))
                .append("required", new BsonArray(required.stream().map(BsonString::new).toList()));
        // The driver's createCollection helper adds a per-command write concern. Use the transaction's concern.
        database.runCommand(session, text("create", name)
                .append("validator", new BsonDocument("$jsonSchema", schema)), BsonDocument.class);
    }

    private void verifyUuid(ClientSession session, String name, BsonBinary uuid) {
        if (uuid == null) throw invalid("MONGODB_TARGET_RECEIPT_MISSING");
        // A transactional read pins the collection identified by MongoDB, even if the name was reused.
        database.runCommand(session, text("find", name).append("collectionUUID", uuid)
                .append("filter", text("_id", "@rivo-layout-check")).append("limit", new BsonInt32(1))
                .append("singleBatch", BsonBoolean.TRUE), BsonDocument.class);
    }

    private <T> T fenced(long epoch, TransactionOptions options, Work<T> work) throws Exception {
        if (activeEpoch != epoch) throw authority.fenced();
        authority.check(epoch);
        return transaction(options, session -> {
            verifyUuid(session, settings.metadataNamespace(), rootUuid);
            var result = metadata.updateOne(session, Filters.and(Filters.eq("_id", ROOT), Filters.eq("epoch", epoch),
                    Filters.eq("binding", binding)), Updates.inc("guard", 1L));
            if (result.getMatchedCount() != 1) throw authority.fenced();
            return work.run(session);
        });
    }

    private <T> T transaction(TransactionOptions options, Work<T> work) throws Exception {
        try (var session = client.startSession()) {
            session.startTransaction(options);
            T value = work.run(session);
            session.commitTransaction();
            return value;
        } catch (MongoException failure) {
            throw classified(failure);
        }
    }

    private BsonDocument requireRoot(BsonDocument root) {
        if (root == null || !binding.equals(string(root, "binding"))) throw invalid("MONGODB_TARGET_RECEIPT_MISSING");
        return root;
    }

    private Layout layout(String table) {
        var value = layouts.get(table);
        if (value == null) throw invalid("MONGODB_TARGET_LAYOUT_MISSING");
        return value;
    }

    private static String snapshotKey(TableSchema table) { return "snapshot:" + table.id; }
    private BsonDocument snapshot(ClientSession session, TableSchema table) {
        return metadata.find(session, Filters.eq("_id", snapshotKey(table))).first();
    }

    private static SnapshotCheckpoint state(BsonDocument receipt, String snapshotId) {
        if (receipt == null || !snapshotId.equals(string(receipt, "snapshot")))
            throw invalid("MONGODB_TARGET_SNAPSHOT_CHANGED");
        var state = new SnapshotCheckpoint();
        state.snapshotId = snapshotId;
        state.state = string(receipt, "state");
        state.nextPart = Math.toIntExact(number(receipt, "nextPart"));
        state.rows = number(receipt, "rows");
        return state;
    }

    private static void requireManifest(TableSchema table, Journal.SnapshotState manifest) {
        if (manifest == null || !table.id.equals(manifest.tableId) || table.version != manifest.schemaVersion
                || !"COMPLETE".equals(manifest.state) || manifest.snapshotId == null)
            throw invalid("MONGODB_TARGET_SNAPSHOT_MANIFEST_INVALID");
    }

    private MongoCollection<BsonDocument> collection(String name) { return database.getCollection(name, BsonDocument.class); }

    private static BsonDocument text(String key, String value) { return new BsonDocument(key, new BsonString(value)); }
    private static String string(BsonDocument doc, String field) { return doc.getString(field).getValue(); }
    private static long number(BsonDocument doc, String field) { return doc.getNumber(field).longValue(); }

    private static void limit(String payload, int limit) {
        if (payload.getBytes(StandardCharsets.UTF_8).length > limit) throw invalid("MONGODB_TARGET_TRANSACTION_LIMIT");
    }

    private static IllegalStateException invalid(String code) { return new IllegalStateException(code); }

    private static SyncFailure classified(MongoException failure) {
        boolean retry = failure instanceof MongoSocketException || failure instanceof MongoTimeoutException
                || failure.hasErrorLabel("TransientTransactionError") || failure.hasErrorLabel("UnknownTransactionCommitResult");
        String code = switch (failure.getCode()) {
            case 13, 18 -> "MONGODB_TARGET_PERMISSION_DENIED";
            case 48 -> "MONGODB_TARGET_COLLECTION_IN_USE";
            case 361 -> "MONGODB_TARGET_COLLECTION_REPLACED";
            case 11000 -> "MONGODB_TARGET_ROW_ALREADY_EXISTS";
            default -> failure instanceof MongoSecurityException ? "MONGODB_TARGET_PERMISSION_DENIED"
                    : retry ? "MONGODB_TARGET_RETRY" : "MONGODB_TARGET_COMMAND_REJECTED";
        };
        return new SyncFailure(code, "MONGODB_TARGET", retry, code, failure, null, 0, null);
    }

    @Override public Map<String,Object> diagnostics() throws Exception {
        return Map.of("id", id(), "consistency", consistency().name(), "checkpoint", checkpoint());
    }

    @Override public void close() { client.close(); }
}
