package io.github.rivomesh;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.OpenSearchHttp;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.cdc.TargetProduct;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

final class OpenSearchSnapshotSource implements SourceAdapter {
    static final String TYPE = "OPENSEARCH";
    private static final String SCOPE = "indices";
    private static final int MAX_DOCUMENT_BYTES = 256 * 1024;
    private static final int MAX_CHUNK_BYTES = 1024 * 1024;
    private final PipelineConfig config;
    private final OpenSearchHttp server;
    private final SourcePosition baseline;
    private final Map<String, String> indexes;

    static void validate(PipelineConfig config) {
        var source = config.source;
        if (source.jdbc == null || source.clusterId == null || !source.clusterId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                || source.nodes == null || !source.nodes.isEmpty() || !Set.of("AUTO", "SINGLE").contains(source.topology))
            throw new IllegalArgumentException("OPENSEARCH_SOURCE_CONFIGURATION_INVALID");
        OpenSearchHttp.address(source.jdbc.url);
        if (!List.of(SCOPE).equals(config.databases) || config.sourceTables.isEmpty()
                || config.sourceTables.get(SCOPE).stream().anyMatch(name -> !OpenSearchHttp.index(name)))
            throw new IllegalArgumentException("OPENSEARCH_SOURCE_SELECT_INDEX");
        if (!config.onlySnapshots() || config.targets.stream().anyMatch(target -> target.product != TargetProduct.POSTGRESQL
                || target.reuseBusinessStructure()))
            throw new IllegalArgumentException("OPENSEARCH_SOURCE_POSTGRESQL_FULL_REQUIRED");
    }

    OpenSearchSnapshotSource(PipelineConfig config) throws Exception {
        this.config = config;
        server = new OpenSearchHttp(config.source.jdbc.url, config.source.username, config.source.password);
        var cluster = server.cluster();
        if (config.source.expectedVersion != null && !config.source.expectedVersion.equals(cluster.version()))
            throw OpenSearchHttp.failure("OPENSEARCH_VERSION_MISMATCH", false);
        indexes = new java.util.TreeMap<>();
        for (String name : config.sourceTables.get(SCOPE)) indexes.put(name, indexId(name));
        baseline = new SourcePosition(ConnectorProtocol.SOURCE_POSITION.version(), TYPE, config.source.clusterId,
                Map.of("cluster", cluster.uuid(), "scope", Codec.sha256(Codec.encode(indexes))));
    }

    private String indexId(String name) throws Exception {
        var definition = server.json("GET", "/" + name, null);
        JsonNode index = definition.path(name);
        String uuid = index.path("settings").path("index").path("uuid").asText();
        if (definition.size() != 1 || uuid.isEmpty() || !index.path("mappings").path("_source").path("enabled").asBoolean(true))
            throw OpenSearchHttp.failure("OPENSEARCH_SOURCE_CONCRETE_INDEX_REQUIRED", false);
        return uuid;
    }

    @Override public List<TableSchema> discover() {
        var result = new ArrayList<TableSchema>();
        indexes.forEach((name, uuid) -> {
            var table = new TableSchema();
            table.id = TableSchema.identity(config.source.clusterId, uuid, name);
            table.database = SCOPE;
            table.name = name;
            table.sourceEngine = TYPE;
            table.columns.add(column("doc_id", TableSchema.Type.STRING));
            table.columns.add(column("document", TableSchema.Type.JSON));
            table.primaryKey.add("doc_id");
            table.validate();
            result.add(table);
        });
        return List.copyOf(result);
    }

    private static TableSchema.Column column(String name, TableSchema.Type type) {
        var column = new TableSchema.Column();
        column.name = name;
        column.type = type;
        column.nullable = false;
        return column;
    }

    void checkRead() throws Exception {
        for (var table : discover()) try (var snapshot = snapshot(table)) { snapshot.next(1); }
    }

    @Override public Snapshot snapshot(TableSchema table) throws Exception {
        if (!indexId(table.name).equals(indexes.get(table.name)))
            throw OpenSearchHttp.failure("OPENSEARCH_SOURCE_INDEX_CHANGED", false);
        return new Scroll(table.name);
    }

    private final class Scroll implements Snapshot {
        private final String index;
        private JsonNode hits;
        private int offset;
        private String cursor;
        private long expected;
        private long consumed;
        private boolean complete;

        private Scroll(String index) { this.index = index; }
        @Override public SourcePosition baseline() { return baseline; }

        @Override public List<List<Cell>> next(int maximumRows) throws Exception {
            var rows = new ArrayList<List<Cell>>();
            int chunkBytes = 0;
            while (!complete && rows.size() < maximumRows) {
                if (hits == null || offset == hits.size()) fetch();
                if (complete) break;
                var hit = hits.get(offset);
                String id = hit.path("_id").textValue();
                var document = hit.path("_source");
                if (id == null || id.isEmpty() || !index.equals(hit.path("_index").asText()) || !document.isObject())
                    throw OpenSearchHttp.failure("OPENSEARCH_SOURCE_DOCUMENT_INVALID", false);
                String body = Codec.encode(document);
                int bytes = body.getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
                if (bytes > MAX_DOCUMENT_BYTES) throw OpenSearchHttp.failure("OPENSEARCH_DOCUMENT_LIMIT", false);
                if (chunkBytes + bytes > MAX_CHUNK_BYTES) break;
                rows.add(List.of(Cell.value(id), Cell.value(body)));
                chunkBytes += bytes;
                ++offset;
                ++consumed;
            }
            return rows;
        }

        private void fetch() throws Exception {
            boolean first = cursor == null;
            var next = first ? server.json("POST", "/" + index + "/_search?scroll=2m&allow_partial_search_results=false",
                    Map.of("size", 16, "sort", List.of("_doc"), "track_total_hits", true, "query", Map.of("match_all", Map.of())))
                    : server.json("POST", "/_search/scroll", Map.of("scroll_id", cursor, "scroll", "2m"));
            String replacement = next.path("_scroll_id").textValue();
            if (replacement == null || replacement.isEmpty()) throw OpenSearchHttp.failure("OPENSEARCH_SCROLL_INVALID", false);
            cursor = replacement;
            OpenSearchHttp.completeSearch(next);
            if (first) {
                var total = next.path("hits").path("total");
                if (!"eq".equals(total.path("relation").asText()) || !total.path("value").isIntegralNumber())
                    throw OpenSearchHttp.failure("OPENSEARCH_SCROLL_INVALID", false);
                expected = total.path("value").asLong();
            }
            hits = next.path("hits").path("hits");
            offset = 0;
            if (hits.isEmpty()) {
                if (expected != consumed || !indexId(index).equals(indexes.get(index)))
                    throw OpenSearchHttp.failure("OPENSEARCH_SOURCE_INDEX_CHANGED", false);
                complete = true;
            }
        }

        @Override public void close() {
            if (cursor == null) return;
            try { server.request("DELETE", "/_search/scroll", Map.of("scroll_id", List.of(cursor)), 200, 404); }
            catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
            catch (Exception ignored) { /* Expired cursors are also removed by the server. */ }
        }
    }

    @Override public String type() { return TYPE; }
    @Override public SourcePosition position() { return baseline; }
    @Override public boolean covers(SourcePosition captured, SourcePosition required) {
        return baseline.equals(captured) && baseline.equals(required);
    }
    @Override public boolean includes(SourcePosition position, String transactionId) { return false; }
    @Override public void requireSeparateDatabase(String driver, String url, String username, String password) { }
    @Override public void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        validateFailover(captured, dependencies);
    }
    @Override public void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        if (captured != null && !baseline.equals(captured) || dependencies.stream().anyMatch(value -> !baseline.equals(value)))
            throw OpenSearchHttp.failure("OPENSEARCH_SOURCE_INDEX_CHANGED", false);
    }
    @Override public Stream stream(SourcePosition captured, Receiver receiver) {
        throw new UnsupportedOperationException("OPENSEARCH_SOURCE_POSTGRESQL_FULL_REQUIRED");
    }
    @Override public void close() { }
}
