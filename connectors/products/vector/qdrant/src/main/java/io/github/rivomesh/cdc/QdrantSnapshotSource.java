package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.NativeSnapshotProvider.SourceSettings;
import io.github.rivomesh.api.SourcePosition;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Reads dense vectors and payloads from selected quiesced Qdrant collections. */
final class QdrantSnapshotSource implements SourceAdapter {
    static final String TYPE = "QDRANT";
    static final String SCOPE = "collections";
    private static final int MAX_POINT_BYTES = 128 * 1024;
    private final String clusterId;
    private final QdrantHttp server;
    private final SourcePosition baseline;
    private final Map<String, QdrantHttp.Collection> collections = new java.util.TreeMap<>();

    QdrantSnapshotSource(SourceSettings settings) throws Exception {
        clusterId = settings.clusterId();
        server = new QdrantHttp(settings.login().endpoint(), settings.login().credential());
        String version = server.version();
        if (settings.expectedVersion() != null && !settings.expectedVersion().equals(version))
            throw QdrantHttp.failure("QDRANT_VERSION_MISMATCH", false);
        var concrete = server.collections(false);
        for (String name : settings.sourceTables().get(SCOPE)) {
            var profile = concrete.contains(name) ? server.collection(name) : null;
            if (profile == null) throw QdrantHttp.failure("QDRANT_SOURCE_CONCRETE_COLLECTION_REQUIRED", false);
            if (profile.layout()!=null && !settings.sameProduct())
                throw QdrantHttp.failure("QDRANT_DENSE_DOT_COLLECTION_REQUIRED",false);
            collections.put(name, profile);
        }
        baseline = new SourcePosition(ConnectorProtocol.SOURCE_POSITION.version(), TYPE, clusterId,
                Map.of("profile", Codec.sha256(Codec.encode(collections)),
                       "endpoint", Codec.sha256(QdrantHttp.address(settings.login().endpoint()).toString())));
    }

    @Override public List<TableSchema> discover() {
        var result = new ArrayList<TableSchema>();
        for (var item : collections.entrySet()) {
            String name = item.getKey();
            var table = new TableSchema();
            table.id = TableSchema.identity(clusterId, SCOPE, name);
            table.database = SCOPE;
            table.name = name;
            table.sourceEngine = TYPE;
            table.columns.add(column("point_id", TableSchema.Type.STRING));
            table.columns.add(column("vector", TableSchema.Type.JSON));
            table.columns.add(column("payload", TableSchema.Type.JSON));
            table.primaryKey.add("point_id");
            table.properties.put("qdrant.vectorDimensions", Integer.toString(item.getValue().size()));
            if (item.getValue().layout()!=null) table.properties.put(QdrantLayout.PROPERTY,item.getValue().layout());
            table.validate();
            result.add(table);
        }
        return List.copyOf(result);
    }

    private static TableSchema.Column column(String name, TableSchema.Type type) {
        var column = new TableSchema.Column();
        column.name = name;
        column.type = type;
        column.nullable = false;
        return column;
    }

    @Override public Snapshot snapshot(TableSchema table) throws Exception {
        var profile = collections.get(table.name);
        if (profile == null || !profile.equals(server.collection(table.name)))
            throw QdrantHttp.failure("QDRANT_SOURCE_COLLECTION_CHANGED", false);
        return new Scan(table.name, profile, server.count(table.name));
    }

    private final class Scan implements Snapshot {
        private final String name;
        private final QdrantHttp.Collection profile;
        private final long expected;
        private JsonNode offset;
        private JsonNode points;
        private int index;
        private long read;
        private boolean finished;

        Scan(String name, QdrantHttp.Collection profile, long expected) {
            this.name = name;
            this.profile = profile;
            this.expected = expected;
        }

        @Override public SourcePosition baseline() { return baseline; }

        @Override public List<List<Cell>> next(int maximumRows) throws Exception {
            var rows = new ArrayList<List<Cell>>();
            int bytes = 0;
            while (!finished && rows.size() < maximumRows) {
                if (points == null || index == points.size()) load();
                if (finished) break;
                var point = points.get(index);
                var id = point.path("id");
                var payload = point.path("payload");
                var vector = point.path("vector");
                QdrantHttp.pointId(id.asText());
                profile.shape().validate(vector);
                if (!payload.isObject() && !payload.isNull())
                    throw QdrantHttp.failure("QDRANT_SOURCE_POINT_INVALID", false);
                String data = Codec.encode(vector);
                String fields = payload.isNull() ? "{}" : Codec.encode(payload);
                int size = data.getBytes(StandardCharsets.UTF_8).length + fields.getBytes(StandardCharsets.UTF_8).length;
                if (size > MAX_POINT_BYTES) throw QdrantHttp.failure("QDRANT_POINT_LIMIT", false);
                if (bytes + size > 1024 * 1024) break;
                rows.add(List.of(Cell.value(id.asText()), Cell.value(data), Cell.value(fields)));
                bytes += size;
                ++index;
                ++read;
            }
            return rows;
        }

        private void load() throws Exception {
            if (points != null && offset == null) {
                finish();
                return;
            }
            var page = server.scroll(name, 16, offset);
            points = page.path("points");
            var replacement = page.path("next_page_offset");
            if (replacement.isNull() || replacement.isMissingNode()) offset = null;
            else {
                QdrantHttp.pointId(replacement.asText());
                if (replacement.equals(offset) || points.isEmpty()) throw QdrantHttp.failure("QDRANT_SCROLL_INVALID", false);
                offset = replacement;
            }
            index = 0;
            if (points.isEmpty()) finish();
        }

        private void finish() throws Exception {
            if (server.count(name) != expected || read != expected || !profile.equals(server.collection(name)))
                throw QdrantHttp.failure("QDRANT_SOURCE_COLLECTION_CHANGED", false);
            finished = true;
        }

        @Override public void close() { }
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
            throw QdrantHttp.failure("QDRANT_SOURCE_COLLECTION_CHANGED", false);
    }
    @Override public Stream stream(SourcePosition captured, Receiver receiver) {
        throw new UnsupportedOperationException("QDRANT_SOURCE_POSTGRESQL_FULL_REQUIRED");
    }
    @Override public void close() { }
}
