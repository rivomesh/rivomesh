package io.github.rivomesh.age;

import io.github.rivomesh.api.NativeSnapshotProvider;
import io.github.rivomesh.cdc.PublicationStore;
import io.github.rivomesh.cdc.SinkAdapter;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;

/** Reads and publishes complete Apache AGE graphs with the original graph entity shape. */
public final class ApacheAgeSnapshotProvider implements NativeSnapshotProvider {
    private static final String PROFILE = "AGE_GRAPH_SNAPSHOT_V1";
    private static final String TABLE = ApacheAgeSnapshotSource.TABLE;

    @Override public Profile profile() {
        return new Profile(ApacheAgeSnapshotSource.TYPE, PROFILE, "AGE", "AGE GRAPH", Workspace.JDBC);
    }

    @Override public void validateEndpoint(String endpoint) {
        if (endpoint == null || !endpoint.startsWith("jdbc:postgresql://"))
            throw new IllegalArgumentException("TARGET_URL_INVALID");
    }

    @Override public void validateSource(SourceSettings settings) {
        if (settings.login().username() == null || settings.login().username().isBlank()
                || settings.clusterId() == null || !settings.clusterId().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}"))
            throw new IllegalArgumentException("AGE_SOURCE_CONFIGURATION_INVALID");
        validateEndpoint(settings.login().endpoint());
        if (settings.namespaces().stream().anyMatch(name -> !ApacheAgeJdbc.graphName(name))
                || settings.sourceTables().values().stream().anyMatch(tables -> !List.of(TABLE).equals(tables)))
            throw new IllegalArgumentException("AGE_SOURCE_GRAPH_REQUIRED");
    }

    @Override public void validateSink(SinkSettings settings) {
        if (settings.mappings().size() != 1 || !"sync_meta".equals(settings.metadataNamespace())
                || !ApacheAgeJdbc.graphName(settings.mappings().values().iterator().next()))
            throw new IllegalArgumentException("AGE_TARGET_GRAPH_NAME_REQUIRED");
        validateEndpoint(settings.login().endpoint());
    }

    @Override public SourceAdapter openSource(SourceSettings settings) throws Exception {
        return new ApacheAgeSnapshotSource(settings);
    }

    @Override public SinkAdapter openSink(SinkSettings settings, PublicationStore store) throws Exception {
        return new ApacheAgeSnapshotSink(settings, store);
    }

    @Override public void validateTable(SinkSettings settings, TableSchema table) {
        ApacheAgeSnapshotSink.validateTable(table);
    }

    @Override public String checkTarget(SinkSettings settings, List<TableSchema> tables) throws Exception {
        for (var table : tables) {
            if (settings.mappings().containsKey(table.database)) validateTable(settings, table);
        }
        return "Apache AGE " + probe(settings.login());
    }

    @Override public String outputName(SinkSettings settings, TableSchema table) { return TABLE; }

    @Override public String columnType(TableSchema.Column column) {
        return "properties".equals(column.name) ? "agtype properties" : "AGE graph entity";
    }

    @Override public String probe(Login login) throws Exception {
        try (var connection = ApacheAgeJdbc.open(login)) {
            return "1.6.0";
        }
    }

    @Override public List<CatalogItem> catalog(Login login, CatalogSelection selection) throws Exception {
        String graph = selection.catalog();
        if (selection.schema() != null || selection.table() != null || graph != null && !validObject(graph))
            throw new IllegalArgumentException("CONNECTION_EXPLORER_SELECTION_INVALID");
        try (var connection = ApacheAgeJdbc.open(login)) {
            List<String> names = graph == null
                    ? ApacheAgeJdbc.graphs(connection).stream().map(ApacheAgeJdbc.Graph::name).toList()
                    : ApacheAgeJdbc.graphId(connection, graph) == null ? List.of() : List.of(TABLE);
            return names.stream()
                    .filter(name -> selection.after() == null || name.compareTo(selection.after()) > 0)
                    .limit(selection.limit() + 1L)
                    .map(name -> new CatalogItem(name, graph == null ? null : "TABLE", null))
                    .toList();
        }
    }

    @Override public boolean validObject(String name) { return ApacheAgeJdbc.graphName(name); }

    @Override public String prepareJdbc(Connection connection) throws SQLException {
        return ApacheAgeJdbc.prepare(connection);
    }
}
