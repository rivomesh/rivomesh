package io.github.rivomesh;

import com.mongodb.MongoException;
import com.mongodb.MongoInterruptedException;
import com.mongodb.MongoSecurityException;
import com.mongodb.MongoSocketException;
import com.mongodb.MongoTimeoutException;
import com.mongodb.client.MongoChangeStreamCursor;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Aggregates;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import com.mongodb.client.model.changestream.FullDocument;
import com.mongodb.client.model.changestream.FullDocumentBeforeChange;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.Change;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.PipelineFailure;
import io.github.rivomesh.cdc.PipelineFailure.Phase;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.SourceTransaction;
import org.bson.BsonDocument;
import org.bson.BsonTimestamp;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;

/** Ordered change stream on a single replica set, with complete commit groups and opaque resume tokens. */
final class MongoChangeStream implements SourceAdapter.Stream {
    private static final int MAX_COMMIT_BYTES = 16 * 1024 * 1024;
    private static final int MAX_RESUME_TOKEN_CHARS = 8192;
    private static final long IDLE_CHECKPOINT_NANOS = TimeUnit.SECONDS.toNanos(30);
    private final SourcePosition identity;
    private final String generation;
    private final BsonTimestamp cut;
    private final MongoClient client;
    private final MongoChangeStreamCursor<ChangeStreamDocument<BsonDocument>> cursor;
    private final Map<String, String> collections;
    private final BiFunction<String, String, String> tableId;
    private final SourceAdapter.Receiver receiver;
    private final int maximumRows;
    private final Thread worker;
    private volatile boolean closed;
    private volatile Exception failure;
    private BsonTimestamp lastTime;
    private BsonDocument lastToken;
    private SourceTransaction pending;
    private BsonDocument lastInCommit;
    private BsonTimestamp pendingTime;
    private int pendingBytes;
    private long lastCheckpoint = System.nanoTime();

    record Offset(BsonTimestamp cut, BsonTimestamp time, BsonDocument token) {}

    private final boolean original;
    MongoChangeStream(SourcePosition identity, String generation, MongoClient client, MongoDatabase db,
                      Map<String, String> collections, BiFunction<String, String, String> tableId,
                      Offset start, int maximumRows, SourceAdapter.Receiver receiver,boolean original) {
        this.original=original;
        this.identity = identity;
        this.generation = generation;
        this.client = client;
        this.collections = Map.copyOf(collections);
        this.tableId = tableId;
        this.maximumRows = maximumRows;
        this.receiver = receiver;
        cut = start.cut();
        lastTime = start.time();
        lastToken = start.token();
        cursor = open(db, collections.keySet(), start);
        worker = Thread.ofVirtual().name("rivomesh-mongodb-cdc").start(this::run);
    }

    static MongoChangeStreamCursor<ChangeStreamDocument<BsonDocument>> open(
            MongoDatabase db, Collection<String> collections, Offset start) {
        var names = collections.stream().sorted().toList();
        var filter = Filters.or(Filters.in("ns.coll", names), Filters.in("to.coll", names),
                Filters.in("operationType", "dropDatabase", "invalidate"));
        var watch = db.watch(List.of(Aggregates.match(filter)), BsonDocument.class)
                .showExpandedEvents(true)
                .fullDocument(FullDocument.WHEN_AVAILABLE)
                .fullDocumentBeforeChange(FullDocumentBeforeChange.WHEN_AVAILABLE)
                .batchSize(32).maxAwaitTime(1, TimeUnit.SECONDS);
        return (start.token() == null ? watch.startAtOperationTime(start.cut()) : watch.resumeAfter(start.token())).cursor();
    }

    static SourcePosition position(SourcePosition identity, BsonTimestamp cut, BsonTimestamp time, BsonDocument token) {
        var payload = new TreeMap<>(identity.getPayload());
        payload.put("snapshotTime", Long.toUnsignedString(cut.getValue()));
        payload.put("clusterTime", Long.toUnsignedString(time.getValue()));
        if (token != null) {
            String encoded = token.toJson(MongoSnapshotSource.BSON_JSON);
            if (token.isEmpty() || encoded.length() > MAX_RESUME_TOKEN_CHARS)
                throw new IllegalStateException("MONGODB_CDC_RESUME_TOKEN_LIMIT");
            payload.put("resumeToken", encoded);
        }
        return new SourcePosition(identity.getFormatVersion(), identity.getSourceType(), identity.getSourceId(), payload);
    }

    static Offset decode(SourcePosition identity, SourcePosition position) {
        if (position == null || position.getFormatVersion() != identity.getFormatVersion()
                || !identity.getSourceType().equals(position.getSourceType()) || !identity.getSourceId().equals(position.getSourceId())
                || !position.getPayload().entrySet().containsAll(identity.getPayload().entrySet()))
            throw new IllegalStateException("MONGODB_SOURCE_IDENTITY_CHANGED");
        try {
            var payload = position.getPayload();
            var cut = new BsonTimestamp(Long.parseUnsignedLong(payload.get("snapshotTime")));
            var time = new BsonTimestamp(Long.parseUnsignedLong(payload.get("clusterTime")));
            String encoded = payload.get("resumeToken");
            BsonDocument token = encoded == null ? null : BsonDocument.parse(encoded);
            if (cut.getValue() == 0 || time.compareTo(cut) < 0
                    || (token == null ? !cut.equals(time) : encoded.length() > MAX_RESUME_TOKEN_CHARS || token.isEmpty()))
                throw new IllegalArgumentException();
            return new Offset(cut, time, token);
        } catch (RuntimeException invalid) {
            throw new IllegalStateException("MONGODB_CDC_CHECKPOINT_INVALID");
        }
    }

    private void run() {
        try (cursor) {
            while (!closed) {
                var previousWatermark = cursor.getResumeToken();
                var event = cursor.tryNext();
                if (event != null) {
                    accept(event);
                    continue;
                }
                if (closed) return;
                if (cursor.getServerCursor() == null) throw new IllegalStateException("MONGODB_CDC_CURSOR_CLOSED");
                var token = cursor.getResumeToken();
                // A new server watermark from an empty batch confirms the scan passed the
                // last delivered operation. A batch boundary alone cannot seal a commit.
                if (token != null && pending != null && !token.equals(previousWatermark) && !token.equals(lastInCommit)) flush();
                if (pending == null && token != null && !token.equals(lastToken)
                        && System.nanoTime() - lastCheckpoint >= IDLE_CHECKPOINT_NANOS)
                    commit(new SourceTransaction(), lastTime, token, true);
            }
        } catch (MongoException problem) {
            if (!closed) failure = classified(problem);
        } catch (Exception problem) {
            if (!closed) failure = problem;
        }
    }

    private void accept(ChangeStreamDocument<BsonDocument> event) throws Exception {
        var time = event.getClusterTime();
        var token = event.getResumeToken();
        if (time == null || token == null) throw new IllegalStateException("MONGODB_CDC_EVENT_INVALID");
        if (time.compareTo(cut) <= 0) return;
        if (time.compareTo(lastTime) <= 0) throw new IllegalStateException("MONGODB_CDC_POSITION_REGRESSED");
        if (pending != null) {
            int order = time.compareTo(pendingTime);
            if (order < 0) throw new IllegalStateException("MONGODB_CDC_POSITION_REGRESSED");
            if (order > 0) flush();
        }
        var operation = event.getOperationTypeString();
        if ("invalidate".equals(operation) || "dropDatabase".equals(operation)
                || "drop".equals(operation) || "rename".equals(operation) || "create".equals(operation))
            throw new IllegalStateException("MONGODB_SOURCE_IDENTITY_CHANGED");
        if ("modify".equals(operation)) throw new IllegalStateException("MONGODB_CDC_COLLECTION_OPTIONS_CHANGED");
        if ("createIndexes".equals(operation) || "dropIndexes".equals(operation)) return;
        var namespace = event.getNamespace();
        var name = namespace == null ? null : namespace.getCollectionName();
        var uuid = event.getExtraElements() == null ? null : event.getExtraElements().get("collectionUUID");
        if (name == null || !identity.getPayload().get("database").equals(namespace.getDatabaseName())
                || uuid == null || !uuid.toString().equals(collections.get(name)))
            throw new IllegalStateException("MONGODB_SOURCE_IDENTITY_CHANGED");
        if (pending == null) {
            pending = new SourceTransaction();
            pendingTime = time;
            if (event.getWallTime() != null) pending.sourceCommittedAt = Instant.ofEpochMilli(event.getWallTime().getValue());
        }
        var change = convert(event, tableId.apply(name, uuid.toString()));
        pendingBytes = Math.addExact(pendingBytes, Codec.encode(change).getBytes(StandardCharsets.UTF_8).length);
        if (pending.changes.size() >= maximumRows || pendingBytes > MAX_COMMIT_BYTES)
            throw new IllegalStateException("MONGODB_CDC_TRANSACTION_LIMIT");
        pending.changes.add(change);
        lastInCommit = token;
    }

    private Change convert(ChangeStreamDocument<BsonDocument> event, String table) {
        var change = new Change();
        change.tableId = table;
        change.eventId = Codec.sha256(event.getResumeToken().toJson(MongoSnapshotSource.BSON_JSON));
        String key = MongoSnapshotSource.documentKey(event.getDocumentKey() == null ? null : event.getDocumentKey().get("_id"));
        switch (event.getOperationTypeString()) {
            case "insert" -> {
                change.operation = Change.Operation.INSERT;
                change.after = image(event.getFullDocument(), key);
            }
            case "update", "replace" -> {
                change.operation = Change.Operation.UPDATE;
                change.before = image(event.getFullDocumentBeforeChange(), key);
                change.after = image(event.getFullDocument(), key);
            }
            case "delete" -> {
                change.operation = Change.Operation.DELETE;
                change.before = image(event.getFullDocumentBeforeChange(), key);
            }
            default -> throw new IllegalStateException("MONGODB_CDC_EVENT_UNSUPPORTED");
        }
        return change;
    }

    private List<Cell> image(BsonDocument document, String key) {
        if (document == null) throw new IllegalStateException("MONGODB_CDC_DOCUMENT_IMAGE_UNAVAILABLE");
        var row = MongoSnapshotSource.row(document,original);
        if (!row.getFirst().value.equals(key)) throw new IllegalStateException("MONGODB_CDC_DOCUMENT_KEY_CHANGED");
        return row;
    }

    private void flush() throws Exception {
        commit(pending, pendingTime, lastInCommit, false);
        pending = null;
        lastInCommit = null;
        pendingBytes = 0;
    }

    private void commit(SourceTransaction transaction, BsonTimestamp time, BsonDocument token, boolean heartbeat) throws Exception {
        transaction.kind = heartbeat ? SourceTransaction.Kind.BARRIER : SourceTransaction.Kind.DATA;
        transaction.streamGeneration = generation;
        transaction.position = position(identity, cut, time, token);
        transaction.id = "mongo:" + Long.toUnsignedString(time.getValue()) + ":"
                + Codec.sha256(transaction.position.getPayload().get("resumeToken"));
        receiver.committed(transaction);
        lastToken = token;
        lastTime = time;
        lastCheckpoint = System.nanoTime();
    }

    static SyncFailure classified(MongoException problem) {
        int code = problem.getCode();
        boolean retryable = problem instanceof MongoSocketException || problem instanceof MongoTimeoutException
                || problem instanceof MongoInterruptedException || problem.hasErrorLabel("ResumableChangeStreamError")
                || code == 43 || code == 10107 || code == 11602;
        String failure = switch (code) {
            case 13, 18 -> "MONGODB_SOURCE_PERMISSION_DENIED";
            case 136, 286 -> "MONGODB_CDC_HISTORY_EXPIRED";
            case 239 -> "MONGODB_CDC_SNAPSHOT_HISTORY_EXPIRED";
            default -> problem instanceof MongoSecurityException ? "MONGODB_SOURCE_PERMISSION_DENIED"
                    : retryable ? "MONGODB_SOURCE_CONNECTION_RETRY" : "MONGODB_SOURCE_COMMAND_REJECTED";
        };
        return new SyncFailure(failure, "MONGODB_SOURCE", retryable, failure, problem, null, 0, null);
    }

    @Override public void check() throws Exception {
        var problem = failure;
        if (problem != null) throw new PipelineFailure(PipelineFailure.phase(problem, Phase.SOURCE_READ), problem);
    }

    @Override public void close() throws InterruptedException {
        closed = true;
        receiver.cancelled();
        try { worker.join(2_000); }
        finally { client.close(); }
        if (worker.isAlive()) worker.join(2_000);
    }
}
