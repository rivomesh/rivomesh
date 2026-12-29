package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.NativeSnapshotProvider.SinkSettings;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Writes an immutable index and publishes its read alias only after all journal parts are confirmed. */
final class OpenSearchSnapshotSink implements SinkAdapter {
    private static final int MAX_DOCUMENT_BYTES = 256 * 1024;
    private static final int MAX_BULK_BYTES = 512 * 1024;
    private final SinkSettings target;
    private final PublicationStore store;
    private final OpenSearchHttp server;
    private final String prefix;
    private final String control;
    private final String owner;
    private final Map<String, TableIndex> tables = new HashMap<>();
    private String root;

    private record TableIndex(String index, String alias, String uuid, SearchDefinition definition) { }
    private record Document(String id, Map<String,String> identity, JsonNode body, String ndjson) { }

    OpenSearchSnapshotSink(SinkSettings target, PublicationStore store) throws Exception {
        this(target,store,new OpenSearchHttp(target.login().endpoint(), target.login().username(), target.login().credential()));
    }

    OpenSearchSnapshotSink(SinkSettings target, PublicationStore store, OpenSearchHttp server) throws Exception {
        this.target = target;
        this.store = store;
        this.server=server;
        prefix = target.mappings().values().iterator().next();
        control = "rivo-os-" + prefix + "-receipts";
        owner = hash(store.pipelineId(), store.generation(), target.subscriptionId(), target.fingerprint());
    }

    static final String PREFIX_PATTERN = "[a-z][a-z0-9]{0,30}";

    static boolean prefix(String value) {
        return value != null && value.matches(PREFIX_PATTERN);
    }

    static void validateTable(TableSchema table) {
        if (!table.name.matches("[a-z][a-z0-9_]{0,30}") || !table.primaryKey.equals(List.of("doc_id"))
                || table.columns.size() != 2 || table.columns.stream().noneMatch(c -> c.name.equals("doc_id") && c.type == TableSchema.Type.STRING)
                || table.columns.stream().noneMatch(c -> c.name.equals("document") && c.type == TableSchema.Type.JSON && !c.nullable))
            throw new IllegalArgumentException("OPENSEARCH_TARGET_DOCUMENT_TABLE_REQUIRED");
    }

    @Override public String id() { return target.subscriptionId(); }
    @Override public boolean includes(TableSchema table) { return target.mappings().containsKey(table.database); }
    @Override public Consistency consistency() { return Consistency.BATCH_PUBLICATION; }
    @Override public Checkpoint checkpoint() throws Exception { return store.checkpoint(); }

    @Override public Checkpoint activate(long epoch) throws Exception {
        var checkpoint = store.activate(epoch);
        if (!target.incremental() && checkpoint.sequence != 0) throw blocked("OPENSEARCH_SNAPSHOT_ONLY");
        String cluster = server.cluster().uuid();
        String pinned = store.progress();
        JsonNode index = ensureIndex(control, owner, pinned == null, true,null);
        root = "OPENSEARCH_SNAPSHOT_V1:" + cluster + ":" + indexUuid(index);
        if (pinned != null && !pinned.equals(root)) throw blocked("OPENSEARCH_TARGET_ORIGIN_CHANGED");
        store.identity(epoch, root);
        if (pinned == null) store.progress(epoch, null, root);
        return checkpoint;
    }

    @Override public void prepare(long epoch, TableSchema table) throws Exception {
        store.check(epoch);
        validateTable(table);
        if (root == null) throw blocked("OPENSEARCH_TARGET_NOT_ACTIVATED");
        String scope = hash(owner, table.id, Codec.encode(table));
        String index = "rivo-os-" + prefix + "-" + scope.substring(0, 32);
        String alias = prefix + "__" + table.name;
        String receiptId = hash("schema", table.id);
        String recorded = receipt(receiptId);
        if (store.schemaPrepared(table) && recorded == null) throw blocked("OPENSEARCH_TARGET_RECEIPT_MISSING");
        var definition=SearchDefinition.from(table);
        JsonNode data = ensureIndex(index, scope, recorded == null, false,definition);
        if (definition!=null) definition.verify(data);
        String uuid = indexUuid(data);
        if (recorded != null && !recorded.equals(uuid))
            throw blocked("OPENSEARCH_TARGET_INDEX_CHANGED");
        if (aliasExists(index, alias) && receipt(hash("seal-ready", table.id)) == null)
            throw blocked("OPENSEARCH_TARGET_ALIAS_IN_USE");
        confirm(receiptId, uuid);
        store.schemaPrepared(epoch, table);
        publication.register(table);
        tables.put(table.id, new TableIndex(index, alias, uuid,definition));
    }

    private JsonNode ensureIndex(String index, String expectedOwner, boolean mayCreate, boolean receiptIndex, SearchDefinition definition) throws Exception {
        var read = server.request("GET", "/" + index, null, 200, 404);
        if (read.status() == 404) {
            if (!mayCreate) throw blocked("OPENSEARCH_TARGET_INDEX_CHANGED");
            Map<String, Object> mappings = receiptIndex
                    ? Map.of("_meta", Map.of("rivomesh_owner", expectedOwner), "dynamic", "strict",
                              "properties", Map.of("value", Map.of("type", "keyword", "index", false)))
                    : Map.of("_meta", Map.of("rivomesh_owner", expectedOwner));
            var created = server.request("PUT", "/" + index,
                    definition!=null?definition.create(expectedOwner):Map.of("settings", Map.of("number_of_shards", 1, "number_of_replicas", 0), "mappings", mappings), 200, 400);
            if (created.status() == 400 && !"resource_already_exists_exception".equals(created.body().path("error").path("type").asText()))
                throw blocked("OPENSEARCH_TARGET_CREATE_REJECTED");
            read = server.request("GET", "/" + index, null, 200);
        }
        var value = read.body().path(index);
        if (read.body().size() != 1 || !expectedOwner.equals(value.path("mappings").path("_meta").path("rivomesh_owner").asText()))
            throw blocked("OPENSEARCH_TARGET_NAMESPACE_IN_USE");
        indexUuid(value);
        return value;
    }

    private static String indexUuid(JsonNode definition) {
        String uuid = definition.path("settings").path("index").path("uuid").asText();
        if (!uuid.matches("[A-Za-z0-9_-]{20,32}")) throw blocked("OPENSEARCH_TARGET_INDEX_CHANGED");
        return uuid;
    }

    @Override public SnapshotCheckpoint beginSnapshot(long epoch, TableSchema table, Journal.SnapshotState manifest) throws Exception {
        store.check(epoch);
        requireManifest(table, manifest);
        var checkpoint = store.snapshot(table.id);
        if (checkpoint == null) {
            store.begin(epoch, table, manifest);
            checkpoint = store.snapshot(table.id);
        }
        if (!manifest.snapshotId.equals(checkpoint.snapshotId))
            throw blocked("OPENSEARCH_TARGET_SNAPSHOT_CHANGED");
        if (checkpoint.nextPart > 0 && receipt(hash("part", manifest.snapshotId, checkpoint.nextPart - 1)) == null)
            throw blocked("OPENSEARCH_TARGET_RECEIPT_MISSING");
        return checkpoint;
    }

    @Override public void snapshotPart(long epoch, TableSchema table, String snapshotId, Journal.SnapshotPart part) throws Exception {
        store.check(epoch);
        var cp = store.snapshot(table.id);
        if (cp == null || !snapshotId.equals(cp.snapshotId) || !"BUILDING".equals(cp.state)
                || part == null || part.rows == null || part.rows.isEmpty() || part.part != cp.nextPart)
            throw blocked("OPENSEARCH_TARGET_PART_INVALID");
        String receiptId = hash("part", snapshotId, part.part);
        String expected = Codec.sha256(Codec.encode(part.rows));
        String recorded = receipt(receiptId);
        if (recorded == null) {
            var data = binding(table);
            requireIndex(data);
            writePart(epoch, table, data.index, part.rows);
            store.check(epoch);
            confirm(receiptId, expected);
        } else if (!expected.equals(recorded)) {
            throw blocked("OPENSEARCH_TARGET_RECEIPT_CHANGED");
        }
        store.part(epoch, table, snapshotId, part.part, part.rows.size(), expected);
    }

    private void writePart(long epoch, TableSchema table, String index, List<List<Cell>> rows) throws Exception {
        int idColumn = table.column("doc_id"), documentColumn = table.column("document");
        var batch = new ArrayList<Document>();
        int bytes = 0;
        for (var row : rows) {
            var identity=SearchDefinition.identity(binding(table).definition,row.get(idColumn).value);
            String id=identity.get("_id");
            var action=new java.util.HashMap<>(identity);
            action.put("_index",index);
            String document = row.get(documentColumn).value;
            if (id == null || id.isEmpty() || id.getBytes(StandardCharsets.UTF_8).length > 512 || document == null)
                throw blocked("OPENSEARCH_TARGET_DOCUMENT_INVALID");
            var parsed = Codec.JSON.readTree(document);
            if (!parsed.isObject()) throw blocked("OPENSEARCH_TARGET_DOCUMENT_INVALID");
            String body = Codec.encode(parsed);
            if (body.getBytes(StandardCharsets.UTF_8).length > MAX_DOCUMENT_BYTES)
                throw blocked("OPENSEARCH_DOCUMENT_LIMIT");
            String payload = Codec.encode(Map.of("create",action)) + "\n" + body + "\n";
            int length = payload.getBytes(StandardCharsets.UTF_8).length;
            if (bytes + length > MAX_BULK_BYTES || batch.size() == 64) {
                bulk(epoch, index, batch);
                batch.clear();
                bytes = 0;
            }
            batch.add(new Document(id, identity, parsed, payload));
            bytes += length;
        }
        if (!batch.isEmpty()) bulk(epoch, index, batch);
    }

    private void bulk(long epoch, String index, List<Document> documents) throws Exception {
        store.check(epoch);
        var content = new StringBuilder();
        for (var value : documents) content.append(value.ndjson);
        var results = server.bulk("/_bulk?wait_for_active_shards=all", content.toString()).path("items");
        if (!results.isArray() || results.size() != documents.size())
            throw OpenSearchHttp.failure("OPENSEARCH_BULK_RESPONSE_INVALID", true);
        var conflicts = new ArrayList<Document>();
        for (int position = 0; position < documents.size(); position++) {
            var item = results.get(position).path("create");
            var wanted = documents.get(position);
            if (!index.equals(item.path("_index").asText()) || !wanted.id.equals(item.path("_id").asText()))
                throw OpenSearchHttp.failure("OPENSEARCH_BULK_RESPONSE_INVALID", true);
            int status = item.path("status").asInt();
            if (status == 201) continue;
            if (status == 409) conflicts.add(wanted);
            else if (status == 429 || status >= 500) throw OpenSearchHttp.failure("OPENSEARCH_BULK_RETRY", true);
            else throw blocked("OPENSEARCH_BULK_DOCUMENT_REJECTED");
        }
        if (conflicts.isEmpty()) return;
        var prior = server.json("POST", "/" + index + "/_mget", Map.of("docs", conflicts.stream().map(Document::identity).toList()))
                .path("docs");
        if (!prior.isArray() || prior.size() != conflicts.size())
            throw OpenSearchHttp.failure("OPENSEARCH_BULK_RESPONSE_INVALID", true);
        for (int i = 0; i < conflicts.size(); i++) {
            var result = prior.get(i);
            var wanted = conflicts.get(i);
            if (!wanted.id.equals(result.path("_id").asText()) || !index.equals(result.path("_index").asText())
                    || !result.path("found").asBoolean() || !wanted.body.equals(result.path("_source")))
                throw blocked("OPENSEARCH_TARGET_DOCUMENT_CONFLICT");
        }
    }

    @Override public void finishSnapshot(long epoch, TableSchema table, Journal.SnapshotState manifest) throws Exception {
        store.check(epoch);
        requireManifest(table, manifest);
        var cp = store.snapshot(table.id);
        if (cp == null || !cp.snapshotId.equals(manifest.snapshotId) || cp.rows != manifest.rows || cp.nextPart != manifest.nextPart)
            throw blocked("OPENSEARCH_TARGET_MANIFEST_MISMATCH");
        var data = binding(table);
        var state = requireIndex(data);
        String ready = hash("seal-ready", table.id);
        String seal = hash(data.uuid, data.alias, manifest.snapshotId, manifest.rows, manifest.nextPart);
        String recorded = receipt(ready);
        if (recorded != null && !recorded.equals(seal)) throw blocked("OPENSEARCH_TARGET_RECEIPT_CHANGED");
        if ("COMPLETE".equals(cp.state)) {
            if (recorded == null || target.incremental() == writeBlocked(state) || !aliasExists(data.index, data.alias))
                throw blocked("OPENSEARCH_TARGET_RECEIPT_MISSING");
            return;
        }
        if (!target.incremental() && !writeBlocked(state)) {
            var locked = server.json("PUT", "/" + data.index + "/_block/write", null);
            if (!locked.path("acknowledged").asBoolean()
                    || !writeBlocked(requireIndex(data))) throw OpenSearchHttp.failure("OPENSEARCH_SEAL_RETRY", true);
        }
        server.json("POST", "/" + data.index + "/_refresh", null);
        var count = server.json("GET", "/" + data.index + "/_count", null);
        if (count.path("_shards").path("failed").asInt(-1) != 0 || count.path("count").asLong(-1) != manifest.rows)
            throw blocked("OPENSEARCH_TARGET_COUNT_MISMATCH");
        store.check(epoch);
        confirm(ready, seal);
        if (!aliasExists(data.index, data.alias)) {
            var actions=new ArrayList<Object>();
            actions.add(Map.of("add",Map.of("index",data.index,"alias",data.alias,"is_write_index",false)));
            if (data.definition!=null) for (String alias:data.definition.aliases()) {
                String destination=prefix+"__"+alias;
                if (server.request("GET","/_alias/"+destination,null,200,404).status()!=404)
                    throw blocked("OPENSEARCH_TARGET_ALIAS_IN_USE");
                actions.add(Map.of("add",Map.of("index",data.index,"alias",destination,"is_write_index",false)));
            }
            var added = server.json("POST", "/_aliases", Map.of("actions",actions));
            if (!added.path("acknowledged").asBoolean() || !aliasExists(data.index, data.alias))
                throw OpenSearchHttp.failure("OPENSEARCH_SEAL_RETRY", true);
        }
        store.finish(epoch, table, manifest);
    }

    private boolean aliasExists(String physical, String name) throws Exception {
        var observed = server.request("GET", "/_alias/" + name, null, 200, 404);
        if (observed.status() == 404) {
            if (server.request("GET", "/" + name, null, 200, 404).status() == 200)
                throw blocked("OPENSEARCH_TARGET_ALIAS_IN_USE");
            return false;
        }
        var alias = observed.body().path(physical).path("aliases").path(name);
        if (observed.body().size() != 1 || !alias.isObject() || alias.path("is_write_index").asBoolean(true)
                || alias.has("filter") || alias.has("routing") || alias.has("search_routing"))
            throw blocked("OPENSEARCH_TARGET_ALIAS_IN_USE");
        return true;
    }

    private static boolean writeBlocked(JsonNode index) {
        return index.path("settings").path("index").path("blocks").path("write").asBoolean(false);
    }

    private JsonNode requireIndex(TableIndex table) throws Exception {
        var value = server.json("GET", "/" + table.index, null).path(table.index);
        if (!table.uuid.equals(indexUuid(value))) throw blocked("OPENSEARCH_TARGET_INDEX_CHANGED");
        if (table.definition!=null) table.definition.verify(value);
        return value;
    }

    private void requireManifest(TableSchema table, Journal.SnapshotState manifest) {
        if (manifest == null || !table.id.equals(manifest.tableId) || manifest.schemaVersion != table.version
                || manifest.snapshotId == null || !"COMPLETE".equals(manifest.state))
            throw blocked("OPENSEARCH_TARGET_MANIFEST_MISMATCH");
        binding(table);
    }

    private TableIndex binding(TableSchema table) {
        var data = tables.get(table.id);
        if (data == null) throw blocked("OPENSEARCH_TARGET_NOT_PREPARED");
        return data;
    }

    private String receipt(String id) throws Exception {
        var found = server.request("GET", "/" + control + "/_doc/" + id, null, 200, 404);
        if (found.status() == 404) return null;
        String value = found.body().path("_source").path("value").textValue();
        if (value == null) throw blocked("OPENSEARCH_TARGET_RECEIPT_CHANGED");
        return value;
    }

    private void confirm(String receipt, String content) throws Exception {
        var result = server.request("PUT", "/" + control + "/_create/" + receipt, Map.of("value", content), 201, 409);
        if (result.status() == 409 && !content.equals(receipt(receipt))) throw blocked("OPENSEARCH_TARGET_RECEIPT_CHANGED");
    }

    private static String hash(Object... values) { return Codec.sha256(Codec.encode(List.of(values))); }
    private static IllegalStateException blocked(String code) { return new IllegalStateException(code); }
    private final io.github.rivomesh.cdc.KeyedPublication publication = new io.github.rivomesh.cdc.KeyedPublication();

    @Override public void apply(long epoch, long sequence, SourceTransaction transaction) throws Exception {
        if (!target.incremental()) throw new UnsupportedOperationException("OPENSEARCH_SNAPSHOT_ONLY");
        publication.apply(store, epoch, sequence, transaction, (digest, rows) -> {
            confirm(hash("intent",sequence),digest);
            for (var row : rows) {
                var data = binding(row.schema());
                if (writeBlocked(requireIndex(data)) || !aliasExists(data.index,data.alias))
                    throw blocked("OPENSEARCH_TARGET_INDEX_CHANGED");
                var identity=new java.util.HashMap<>(SearchDefinition.identity(data.definition,row.key().getFirst().value));
                identity.put("_index",data.index);
                String id=identity.get("_id");
                if (id.isEmpty() || id.getBytes(StandardCharsets.UTF_8).length > 512)
                    throw blocked("OPENSEARCH_TARGET_DOCUMENT_INVALID");
                String action = row.image()==null ? "delete" : "index";
                String body = Codec.encode(Map.of(action,identity))+"\n";
                if (row.image()!=null) {
                    String raw = row.image().get(row.schema().column("document")).value;
                    if (raw==null || raw.getBytes(StandardCharsets.UTF_8).length>MAX_DOCUMENT_BYTES)
                        throw blocked("OPENSEARCH_TARGET_DOCUMENT_INVALID");
                    var doc = Codec.JSON.readTree(raw);
                    if (!doc.isObject()) throw blocked("OPENSEARCH_TARGET_DOCUMENT_INVALID");
                    body += Codec.encode(doc)+"\n";
                }
                store.check(epoch);
                var result = server.bulk("/_bulk?wait_for_active_shards=all&refresh=true",body).path("items").path(0).path(action);
                int status = result.path("status").asInt();
                if (!id.equals(result.path("_id").asText()) || !data.index.equals(result.path("_index").asText())
                        || result.has("error") || !(status==200 || status==201 || row.image()==null && status==404
                        && "not_found".equals(result.path("result").asText())))
                    throw OpenSearchHttp.failure("OPENSEARCH_APPLY_UNCONFIRMED",true);
            }
        });
    }
    @Override public Map<String, Object> diagnostics() {
        return Map.of("id", id(), "consistency", consistency().name());
    }
    @Override public void close() { }
}
