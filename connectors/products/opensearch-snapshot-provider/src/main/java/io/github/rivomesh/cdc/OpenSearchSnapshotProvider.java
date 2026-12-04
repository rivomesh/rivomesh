package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.NativeSnapshotProvider;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

public final class OpenSearchSnapshotProvider implements NativeSnapshotProvider {
    private static final Profile PROFILE = new Profile("OPENSEARCH", "opensearch-snapshot", "OPENSEARCH",
            "OPENSEARCH INDEX", Workspace.SELECT);
    private static final int CELL_LIMIT = 8_192;

    @Override public Profile profile() { return PROFILE; }

    @Override public void validateEndpoint(String endpoint) { OpenSearchHttp.address(endpoint); }

    @Override public void validateSource(SourceSettings settings) {
        if (settings.clusterId() == null || !settings.clusterId().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}"))
            throw new IllegalArgumentException("OPENSEARCH_SOURCE_CONFIGURATION_INVALID");
        validateEndpoint(settings.login().endpoint());
        var indexes = settings.sourceTables().getOrDefault(OpenSearchSnapshotSource.SCOPE, List.of());
        if (!List.of(OpenSearchSnapshotSource.SCOPE).equals(settings.namespaces())
                || indexes.isEmpty() || indexes.stream().anyMatch(name -> !OpenSearchHttp.index(name)))
            throw new IllegalArgumentException("OPENSEARCH_SOURCE_SELECT_INDEX");
    }

    @Override public void validateSink(SinkSettings settings) {
        validateEndpoint(settings.login().endpoint());
        if (settings.mappings().size() != 1 || !"sync_meta".equals(settings.metadataNamespace())
                || !OpenSearchSnapshotSink.prefix(prefix(settings)))
            throw new IllegalArgumentException("OPENSEARCH_TARGET_PREFIX_REQUIRED");
    }

    @Override public SourceAdapter openSource(SourceSettings settings) throws Exception {
        validateSource(settings);
        return new OpenSearchSnapshotSource(settings);
    }

    @Override public SinkAdapter openSink(SinkSettings settings, PublicationStore store) throws Exception {
        validateSink(settings);
        return new OpenSearchSnapshotSink(settings, store);
    }

    @Override public void validateTable(SinkSettings settings, TableSchema table) {
        OpenSearchSnapshotSink.validateTable(table);
    }

    @Override public String checkTarget(SinkSettings settings, List<TableSchema> tables) throws Exception {
        validateSink(settings);
        for (var table : tables) if (settings.mappings().containsKey(table.database)) validateTable(settings, table);
        return "OpenSearch " + server(settings.login()).cluster().version();
    }

    @Override public String outputName(SinkSettings settings, TableSchema table) {
        return prefix(settings) + "__" + table.name;
    }

    @Override public String columnType(TableSchema.Column column) {
        return column.type == TableSchema.Type.JSON ? "JSON" : "KEYWORD";
    }

    @Override public String probe(Login login) throws Exception {
        return server(login).cluster().version();
    }

    @Override public List<CatalogItem> catalog(Login login, CatalogSelection selection) throws Exception {
        if (selection.schema() != null || selection.table() != null
                || selection.catalog() != null && !OpenSearchSnapshotSource.SCOPE.equals(selection.catalog()))
            throw new IllegalArgumentException("CONNECTION_EXPLORER_SELECTION_INVALID");
        var server = server(login);
        server.cluster();
        var names = selection.catalog() == null ? List.of(OpenSearchSnapshotSource.SCOPE) : server.indices(false);
        return names.stream().filter(name -> selection.after() == null || name.compareTo(selection.after()) > 0)
                .limit(selection.limit() + 1L).map(name -> new CatalogItem(name,
                        selection.catalog() == null ? null : "TABLE", null)).toList();
    }

    @Override public Preview query(Login login, JsonNode request, int limit) throws Exception {
        if (!request.isObject()) throw invalid();
        for (var fields = request.fieldNames(); fields.hasNext();) {
            String field = fields.next();
            if (!"operation".equals(field) && !"index".equals(field)) throw invalid();
        }
        String operation = argument(request, "operation");
        var server = server(login);
        server.cluster();
        if ("indices".equals(operation) && request.size() == 1)
            return preview(List.of("index"), server.indices(true).stream().limit(limit + 1L).map(List::of).toList(), limit);
        if (!"search".equals(operation)) throw invalid();
        int page = Math.min(20, limit);
        var rows = new ArrayList<List<String>>();
        for (var hit : server.search(argument(request, "index"), page + 1))
            rows.add(List.of(hit.path("_id").asText(), bounded(hit.path("_source").toString())));
        return preview(List.of("_id", "_source"), rows, page);
    }

    @Override public boolean validObject(String name) { return OpenSearchHttp.index(name); }

    @Override public Preview select(Login login, String boundedSql, int limit) throws Exception {
        var server = server(login);
        server.cluster();
        var response = server.json("POST", "/_plugins/_sql?format=jdbc", Map.of("query", boundedSql));
        var schema = response.path("schema");
        var records = response.path("datarows");
        if (!schema.isArray() || schema.isEmpty() || schema.size() > 128 || !records.isArray())
            throw OpenSearchHttp.failure("OPENSEARCH_RESPONSE_INVALID", false);
        var columns = new ArrayList<String>();
        for (var field : schema) columns.add(bounded(field.path("alias").asText(field.path("name").asText())));
        var rows = new ArrayList<List<String>>();
        for (var record : records) {
            if (!record.isArray() || record.size() != columns.size())
                throw OpenSearchHttp.failure("OPENSEARCH_RESPONSE_INVALID", false);
            var row = new ArrayList<String>();
            for (var value : record) row.add(value.isNull() ? null : bounded(value.isTextual() ? value.asText() : value.toString()));
            rows.add(Collections.unmodifiableList(row));
            if (rows.size() > limit) break;
        }
        return preview(columns, rows, limit);
    }

    private static String prefix(SinkSettings settings) { return settings.mappings().values().iterator().next(); }

    private static OpenSearchHttp server(Login login) {
        return new OpenSearchHttp(login.endpoint(), login.username(), login.credential());
    }

    private static Preview preview(List<String> columns, List<List<String>> rows, int limit) {
        return new Preview(columns, List.copyOf(rows.subList(0, Math.min(rows.size(), limit))), rows.size() > limit);
    }

    private static String bounded(String text) {
        return text == null || text.length() <= CELL_LIMIT ? text : text.substring(0, CELL_LIMIT);
    }

    private static String argument(JsonNode request, String field) {
        String value = request.path(field).textValue();
        if (value == null || value.isEmpty() || value.length() > 512 || value.chars().anyMatch(Character::isISOControl))
            throw invalid();
        return value;
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("DATA_WORKSPACE_REQUEST_INVALID");
    }
}
