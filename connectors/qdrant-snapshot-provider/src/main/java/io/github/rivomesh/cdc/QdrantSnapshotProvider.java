package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.NativeSnapshotProvider;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** Qdrant's native dense-vector snapshot and alias publication profile. */
public final class QdrantSnapshotProvider implements NativeSnapshotProvider {
    private static final Profile PROFILE = new Profile("QDRANT", "qdrant-snapshot-v1", "QDRANT", "QDRANT COLLECTION", Workspace.QUERY);
    private static final int CELL_LIMIT = 8_192;

    @Override public Profile profile() { return PROFILE; }

    @Override public void validateEndpoint(String endpoint) { QdrantHttp.address(endpoint); }

    @Override public boolean validObject(String name) { return QdrantHttp.business(name); }

    @Override public void validateSource(SourceSettings settings) {
        if (settings.clusterId() == null || !settings.clusterId().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}"))
            throw new IllegalArgumentException("QDRANT_SOURCE_CONFIGURATION_INVALID");
        validateEndpoint(settings.login().endpoint());
        var selected = settings.sourceTables().get(QdrantSnapshotSource.SCOPE);
        if (!List.of(QdrantSnapshotSource.SCOPE).equals(settings.namespaces()) || selected == null || selected.isEmpty()
                || selected.stream().anyMatch(name -> !validObject(name)))
            throw new IllegalArgumentException("QDRANT_SOURCE_SELECT_COLLECTION");
    }

    @Override public void validateSink(SinkSettings settings) {
        if (settings.mappings().size() != 1 || !"sync_meta".equals(settings.metadataNamespace())
                || !QdrantSnapshotSink.prefix(settings.mappings().values().iterator().next()))
            throw new IllegalArgumentException("QDRANT_TARGET_PREFIX_REQUIRED");
        dimensions(settings);
    }

    static int dimensions(SinkSettings settings) {
        String raw = settings.options().get("vectorDimensions");
        if (raw != null && raw.matches("[1-9][0-9]{0,3}")) {
            int dimensions = Integer.parseInt(raw);
            if (dimensions <= QdrantHttp.MAX_DIMENSIONS) return dimensions;
        }
        throw new IllegalArgumentException("QDRANT_VECTOR_DIMENSION_REQUIRED");
    }

    @Override public SourceAdapter openSource(SourceSettings settings) throws Exception {
        return new QdrantSnapshotSource(settings);
    }

    @Override public SinkAdapter openSink(SinkSettings settings, PublicationStore store) throws Exception {
        return new QdrantSnapshotSink(settings, store);
    }

    @Override public void validateTable(SinkSettings settings, TableSchema table) {
        QdrantSnapshotSink.validateTable(table);
    }

    @Override public String checkTarget(SinkSettings settings, List<TableSchema> tables) throws Exception {
        for (var table : tables)
            if (settings.mappings().containsKey(table.database)) validateTable(settings, table);
        return probe(settings.login());
    }

    @Override public String outputName(SinkSettings settings, TableSchema table) {
        return settings.mappings().get(table.database) + "__" + table.name;
    }

    @Override public String columnType(TableSchema.Column column) {
        return switch (column.name) {
            case "vector" -> "Float32[]";
            case "point_id" -> "Qdrant Point ID";
            default -> "JSON payload";
        };
    }

    @Override public String probe(Login login) throws Exception { return "Qdrant " + vector(login).version(); }

    @Override public List<CatalogItem> catalog(Login login, CatalogSelection selection) throws Exception {
        if (selection.schema() != null || selection.table() != null
                || selection.catalog() != null && !QdrantSnapshotSource.SCOPE.equals(selection.catalog()))
            throw new IllegalArgumentException("CONNECTION_EXPLORER_SELECTION_INVALID");
        var server = vector(login);
        server.version();
        var names = selection.catalog() == null ? List.of(QdrantSnapshotSource.SCOPE) : server.collections(false);
        return names.stream().filter(name -> selection.after() == null || name.compareTo(selection.after()) > 0)
                .limit(selection.limit() + 1L).map(name -> new CatalogItem(name,
                        selection.catalog() == null ? null : "TABLE", null)).toList();
    }

    @Override public Preview query(Login login, JsonNode request, int limit) throws Exception {
        var fields = new HashSet<String>();
        request.fieldNames().forEachRemaining(fields::add);
        if (!Set.of("operation", "collection", "offset").containsAll(fields)) throw invalid();
        String operation = arg(request, "operation");
        var server = vector(login);
        server.version();
        if ("collections".equals(operation) && request.size() == 1) {
            var rows = server.collections(true).stream().limit(limit + 1L).map(List::of).toList();
            return new Preview(List.of("collection"), List.copyOf(rows.subList(0, Math.min(rows.size(), limit))), rows.size() > limit);
        }
        String collection = arg(request, "collection");
        if (!"scroll".equals(operation) || !validObject(collection)) throw invalid();
        JsonNode offset = request.has("offset") ? QdrantHttp.pointId(arg(request, "offset")) : null;
        var results = server.scroll(collection, Math.min(20, limit), offset);
        var rows = new ArrayList<List<String>>();
        var next = results.path("next_page_offset");
        for (var point : results.path("points"))
            rows.add(List.of(point.path("id").asText(), bounded(point.path("vector").toString()),
                    bounded(point.path("payload").toString()), next.asText("")));
        return new Preview(List.of("point_id", "vector", "payload", "next_offset"), List.copyOf(rows),
                !next.isMissingNode() && !next.isNull());
    }

    private static QdrantHttp vector(Login login) { return new QdrantHttp(login.endpoint(), login.credential()); }

    private static String bounded(String text) { return text.length() <= CELL_LIMIT ? text : text.substring(0, CELL_LIMIT); }

    private static String arg(JsonNode request, String field) {
        String value = request.path(field).textValue();
        if (value == null || value.isEmpty() || value.length() > 512 || value.chars().anyMatch(Character::isISOControl))
            throw invalid();
        return value;
    }

    private static IllegalArgumentException invalid() { return new IllegalArgumentException("DATA_WORKSPACE_REQUEST_INVALID"); }
}
