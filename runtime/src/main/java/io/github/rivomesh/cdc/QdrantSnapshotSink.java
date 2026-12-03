package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.PipelineConfig;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Stages a full set of dense vectors before publishing a dedicated collection alias. */
public final class QdrantSnapshotSink implements SinkAdapter {
    private static final int MAX_POINT_BYTES = 128 * 1024;
    private static final int MAX_BATCH_BYTES = 512 * 1024;
    private final PipelineConfig.Target target;
    private final PublicationStore store;
    private final QdrantHttp server;
    private final String prefix;
    private final String control;
    private final String owner;
    private final int dimensions;
    private final Map<String, Binding> tables = new HashMap<>();
    private String root;
    private record Binding(String collection, String alias, String identity, String owner) {}

    public QdrantSnapshotSink(PipelineConfig.Target target, PublicationStore store, String fingerprint) throws Exception {
        this.target = target;
        this.store = store;
        server = new QdrantHttp(target.url, target.password);
        prefix = target.mappings.values().iterator().next();
        control = "rivo_qd_" + prefix + "_receipts";
        owner = hash(store.pipelineId(), store.generation(), target.id, fingerprint);
        dimensions = target.qdrant.dimensions;
    }

    public static boolean prefix(String value) { return value != null && value.matches("[a-z][a-z0-9]{0,30}"); }

    public static void validateTable(TableSchema table) {
        if (!table.name.matches("[a-z][a-z0-9_]{0,30}") || !table.primaryKey.equals(List.of("point_id")) || table.columns.size() != 3
                || table.columns.stream().noneMatch(c -> c.name.equals("point_id") && c.type == TableSchema.Type.STRING)
                || table.columns.stream().noneMatch(c -> c.name.equals("vector") && c.type == TableSchema.Type.JSON && !c.nullable)
                || table.columns.stream().noneMatch(c -> c.name.equals("payload") && c.type == TableSchema.Type.JSON && !c.nullable))
            throw new IllegalArgumentException("QDRANT_TARGET_VECTOR_TABLE_REQUIRED");
    }

    public static String check(PipelineConfig.Target target, List<TableSchema> schemas) throws Exception {
        for (var table : schemas) if (target.includes(table)) validateTable(table);
        return "Qdrant " + new QdrantHttp(target.url, target.password).version();
    }

    @Override public String id() { return target.id; }
    @Override public boolean includes(TableSchema schema) { return target.includes(schema); }
    @Override public Consistency consistency() { return Consistency.BATCH_PUBLICATION; }
    @Override public Checkpoint checkpoint() throws Exception { return store.checkpoint(); }

    @Override public Checkpoint activate(long epoch) throws Exception {
        var checkpoint = store.activate(epoch);
        if (checkpoint.sequence != 0) throw blocked("QDRANT_SNAPSHOT_ONLY");
        server.version();
        String pinned = store.progress();
        String identity = ensure(control, owner, 1, pinned == null);
        root = "QDRANT_SNAPSHOT_V1:" + identity;
        if (pinned != null && !pinned.equals(root)) throw blocked("QDRANT_TARGET_IDENTITY_CHANGED");
        store.identity(epoch, root);
        if (pinned == null) store.progress(epoch, null, root);
        return checkpoint;
    }

    @Override public void prepare(long epoch, TableSchema schema) throws Exception {
        store.check(epoch);
        validateTable(schema);
        if (root == null) throw blocked("QDRANT_TARGET_NOT_ACTIVATED");
        String binding = hash(owner, schema.id, Codec.encode(schema));
        String collection = "rivo_qd_" + prefix + "_" + binding.substring(0, 30);
        String alias = prefix + "__" + schema.name;
        String receiptId = hash("schema", schema.id);
        String recorded = receipt(receiptId);
        if (store.schemaPrepared(schema) && recorded == null) throw blocked("QDRANT_TARGET_RECEIPT_MISSING");
        String identity = ensure(collection, binding, dimensions, recorded == null);
        if (recorded != null && !recorded.equals(identity)) throw blocked("QDRANT_TARGET_IDENTITY_CHANGED");
        if (aliasExists(collection, alias) && receipt(hash("seal", schema.id)) == null) throw blocked("QDRANT_TARGET_ALIAS_IN_USE");
        confirm(receiptId, identity);
        store.schemaPrepared(epoch, schema);
        tables.put(schema.id, new Binding(collection, alias, identity, binding));
    }

    private String ensure(String name, String binding, int size, boolean mayCreate) throws Exception {
        var meta = server.collection(name);
        if (meta == null && mayCreate) {
            server.raw("PUT", "/collections/" + name, Map.of("vectors", Map.of("size", size, "distance", "Dot"),
                    "metadata", Map.of("rivomesh_owner", binding, "rivomesh_identity", UUID.randomUUID().toString())),
                    200, 201, 400, 409);
            meta = server.collection(name);
        }
        if (meta == null) throw blocked("QDRANT_TARGET_IDENTITY_CHANGED");
        if (!binding.equals(meta.owner()) || size != meta.size() || meta.identity() == null
                || !meta.identity().matches("[a-f0-9-]{36}"))
            throw blocked("QDRANT_TARGET_NAMESPACE_IN_USE");
        return meta.identity();
    }

    @Override public SnapshotCheckpoint beginSnapshot(long epoch, TableSchema schema, Journal.SnapshotState snapshot) throws Exception {
        store.check(epoch);
        requireManifest(schema, snapshot);
        var cp = store.snapshot(schema.id);
        if (cp == null) {
            store.begin(epoch, schema, snapshot);
            cp = store.snapshot(schema.id);
        }
        if (!snapshot.snapshotId.equals(cp.snapshotId)) throw blocked("QDRANT_TARGET_MANIFEST_CHANGED");
        if (cp.nextPart > 0 && receipt(hash("part", snapshot.snapshotId, cp.nextPart - 1)) == null)
            throw blocked("QDRANT_TARGET_RECEIPT_MISSING");
        return cp;
    }

    @Override public void snapshotPart(long epoch, TableSchema schema, String snapshot, Journal.SnapshotPart part) throws Exception {
        store.check(epoch);
        var cp = store.snapshot(schema.id);
        if (cp == null || !snapshot.equals(cp.snapshotId) || !"BUILDING".equals(cp.state)
                || part == null || part.rows == null || part.rows.isEmpty() || part.part != cp.nextPart)
            throw blocked("QDRANT_TARGET_PART_INVALID");
        String receiptId = hash("part", snapshot, part.part);
        String expected = Codec.sha256(Codec.encode(part.rows));
        String recorded = receipt(receiptId);
        if (recorded == null) {
            var data = binding(schema);
            verify(data);
            writePart(epoch, data.collection, schema, part.rows);
            store.check(epoch);
            confirm(receiptId, expected);
        } else if (!expected.equals(recorded)) {
            throw blocked("QDRANT_TARGET_RECEIPT_CHANGED");
        }
        store.part(epoch, schema, snapshot, part.part, part.rows.size(), expected);
    }

    private void writePart(long epoch, String name, TableSchema schema, List<List<Cell>> rows) throws Exception {
        var batch = new ArrayList<ObjectNode>();
        int bytes = 0;
        for (var row : rows) {
            var vector = json(row.get(schema.column("vector")).value);
            var payload = json(row.get(schema.column("payload")).value);
            if (!payload.isObject()) throw blocked("QDRANT_TARGET_PAYLOAD_OBJECT_REQUIRED");
            QdrantHttp.verifyVector(vector, dimensions);
            var point = Codec.JSON.createObjectNode();
            point.set("id", QdrantHttp.pointId(row.get(schema.column("point_id")).value));
            point.set("vector", vector);
            point.set("payload", payload);
            int size = Codec.encode(point).getBytes(StandardCharsets.UTF_8).length;
            if (size > MAX_POINT_BYTES) throw blocked("QDRANT_POINT_LIMIT");
            if (bytes + size > MAX_BATCH_BYTES || batch.size() == 32) {
                write(epoch, name, batch);
                batch.clear();
                bytes = 0;
            }
            batch.add(point);
            bytes += size;
        }
        if (!batch.isEmpty()) write(epoch, name, batch);
    }

    private static JsonNode json(String value) throws Exception {
        if (value == null) throw blocked("QDRANT_TARGET_POINT_INVALID");
        return Codec.JSON.readTree(value);
    }

    private void write(long epoch, String name, List<ObjectNode> points) throws Exception {
        store.check(epoch);
        var prior = points(name, points.stream().map(p -> p.get("id")).toList(), true);
        var missing = new ArrayList<ObjectNode>();
        for (var expected : points) {
            var actual = prior.get(expected.get("id").asText());
            if (actual == null) missing.add(expected);
            else samePoint(expected, actual);
        }
        if (!missing.isEmpty()) {
            upsert(name, missing);
            var observed = points(name, missing.stream().map(p -> p.get("id")).toList(), true);
            for (var expected : missing) samePoint(expected, observed.get(expected.get("id").asText()));
        }
    }

    private static void samePoint(JsonNode expected, JsonNode observed) {
        if (observed == null || !expected.path("id").asText().equals(observed.path("id").asText()))
            throw blocked("QDRANT_TARGET_POINT_UNCONFIRMED");
        var vector = expected.path("vector");
        var actual = observed.path("vector");
        var payload = observed.path("payload");
        if (vector.size() != actual.size() || !(expected.path("payload").equals(payload)
                || expected.path("payload").isEmpty() && (payload.isNull() || payload.isMissingNode())))
            throw blocked("QDRANT_TARGET_POINT_CHANGED");
        for (int i = 0; i < vector.size(); i++) if (Float.compare(vector.get(i).floatValue(), actual.get(i).floatValue()) != 0)
            throw blocked("QDRANT_TARGET_POINT_CHANGED");
    }

    private Map<String, JsonNode> points(String collection, List<JsonNode> ids, boolean vector) throws Exception {
        var observed = server.json("POST", "/collections/" + collection + "/points",
                Map.of("ids", ids, "with_payload", true, "with_vector", vector));
        if (!observed.isArray()) throw blocked("QDRANT_TARGET_RESPONSE_INVALID");
        var result = new HashMap<String, JsonNode>();
        for (var point : observed) result.put(point.path("id").asText(), point);
        return result;
    }

    private void upsert(String collection, List<ObjectNode> values) throws Exception {
        var result = server.json("PUT", "/collections/" + collection + "/points?wait=true&ordering=strong", Map.of("points", values));
        if (!"completed".equals(result.path("status").asText()))
            throw QdrantHttp.failure("QDRANT_TARGET_WRITE_UNCONFIRMED", true);
    }

    @Override public void finishSnapshot(long epoch, TableSchema schema, Journal.SnapshotState snapshot) throws Exception {
        store.check(epoch);
        requireManifest(schema, snapshot);
        var cp = store.snapshot(schema.id);
        if (cp == null || !snapshot.snapshotId.equals(cp.snapshotId) || cp.rows != snapshot.rows || cp.nextPart != snapshot.nextPart)
            throw blocked("QDRANT_TARGET_MANIFEST_CHANGED");
        var data = binding(schema);
        verify(data);
        String ready = hash("seal", schema.id);
        String expected = hash(data.identity, data.alias, snapshot.snapshotId, snapshot.rows, snapshot.nextPart);
        String recorded = receipt(ready);
        if (recorded != null && !expected.equals(recorded)) throw blocked("QDRANT_TARGET_RECEIPT_CHANGED");
        if (server.count(data.collection) != snapshot.rows) throw blocked("QDRANT_TARGET_COUNT_MISMATCH");
        if ("COMPLETE".equals(cp.state)) {
            if (recorded == null || !aliasExists(data.collection, data.alias)) throw blocked("QDRANT_TARGET_RECEIPT_MISSING");
            return;
        }
        confirm(ready, expected);
        store.check(epoch);
        if (!aliasExists(data.collection, data.alias)) {
            server.json("POST", "/collections/aliases", Map.of("actions", List.of(Map.of("create_alias",
                    Map.of("collection_name", data.collection, "alias_name", data.alias)))));
            if (!aliasExists(data.collection, data.alias)) throw QdrantHttp.failure("QDRANT_ALIAS_UNCONFIRMED", true);
        }
        store.finish(epoch, schema, snapshot);
    }

    private boolean aliasExists(String collection, String alias) throws Exception {
        for (var candidate : server.json("GET", "/aliases", null).path("aliases")) {
            if (alias.equals(candidate.path("alias_name").asText())) {
                if (!collection.equals(candidate.path("collection_name").asText())) throw blocked("QDRANT_TARGET_ALIAS_IN_USE");
                return true;
            }
        }
        if (server.collections(false).contains(alias)) throw blocked("QDRANT_TARGET_ALIAS_IN_USE");
        return false;
    }

    private void verify(Binding target) throws Exception {
        if (!target.identity.equals(ensure(target.collection, target.owner, dimensions, false)))
            throw blocked("QDRANT_TARGET_IDENTITY_CHANGED");
    }

    private void requireManifest(TableSchema table, Journal.SnapshotState manifest) {
        if (manifest == null || !table.id.equals(manifest.tableId) || manifest.schemaVersion != table.version
                || manifest.snapshotId == null || !"COMPLETE".equals(manifest.state))
            throw blocked("QDRANT_TARGET_MANIFEST_CHANGED");
        binding(table);
    }

    private Binding binding(TableSchema schema) {
        var value = tables.get(schema.id);
        if (value == null) throw blocked("QDRANT_TARGET_NOT_PREPARED");
        return value;
    }

    private String receipt(String receiptId) throws Exception {
        var id = receiptPoint(receiptId);
        var found = points(control, List.of(id), false).get(id.asText());
        if (found == null) return null;
        String value = found.path("payload").path("value").textValue();
        if (value == null) throw blocked("QDRANT_TARGET_RECEIPT_CHANGED");
        return value;
    }

    private void confirm(String receiptId, String content) throws Exception {
        String saved = receipt(receiptId);
        if (saved == null) {
            var point = Codec.JSON.createObjectNode();
            point.set("id", receiptPoint(receiptId));
            point.putArray("vector").add(0);
            point.putObject("payload").put("value", content);
            upsert(control, List.of(point));
            saved = receipt(receiptId);
        }
        if (!content.equals(saved)) throw blocked("QDRANT_TARGET_RECEIPT_CHANGED");
    }

    private static JsonNode receiptPoint(String receiptId) {
        return Codec.JSON.getNodeFactory().textNode(UUID.nameUUIDFromBytes(receiptId.getBytes(StandardCharsets.UTF_8)).toString());
    }
    private static String hash(Object... parts) { return Codec.sha256(Codec.encode(List.of(parts))); }
    private static IllegalStateException blocked(String code) { return new IllegalStateException(code); }
    @Override public void apply(long epoch, long sequence, SourceTransaction transaction) {
        throw new UnsupportedOperationException("QDRANT_SNAPSHOT_ONLY");
    }
    @Override public Map<String, Object> diagnostics() { return Map.of("id", id(), "consistency", consistency().name()); }
    @Override public void close() { }
}
