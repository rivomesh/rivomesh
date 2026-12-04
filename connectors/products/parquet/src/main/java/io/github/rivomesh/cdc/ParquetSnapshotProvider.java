package io.github.rivomesh.cdc;

import io.github.rivomesh.api.SnapshotFileProvider;

import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/** Mounted Apache Parquet document snapshots and typed relational exports. */
public final class ParquetSnapshotProvider implements SnapshotFileProvider {
    private static final int WORKSPACE_CELL_LIMIT = 8_192;

    @Override public Profile profile() {
        return new Profile(ParquetSnapshotSource.TYPE, "Apache Parquet", "PARQUET_DOCS_V1",
                ParquetSnapshotSource.SCOPE, "RIVOMESH_PARQUET_ROOT", "parquet://local/documents",
                "META-INF/rivomesh/parquet/logo.png");
    }

    @Override public boolean verified(Role role) { return true; }

    @Override public void validateConnection(String endpoint) { ParquetFiles.dataset(endpoint); }

    @Override public void validateSource(SourceSettings settings) {
        validateConnection(settings.endpoint());
        if (settings.files().stream().anyMatch(file -> !ParquetFiles.identifier(file)))
            throw new IllegalArgumentException("PARQUET_SOURCE_SELECT_FILES");
    }

    @Override public void validateSink(SinkSettings settings) {
        if (settings.mappings().size() != 1
                || !ParquetSnapshotSink.prefix(settings.mappings().values().iterator().next()))
            throw new IllegalArgumentException("PARQUET_TARGET_PREFIX_REQUIRED");
    }

    @Override public String probe(String endpoint, Role role) throws Exception {
        var root = ParquetFiles.directory(endpoint);
        if (role == Role.SINK && !Files.isWritable(root))
            throw new IllegalStateException("PARQUET_DATASET_NOT_WRITABLE");
        try (var engine = ParquetFiles.engine()) { return "Apache Parquet"; }
    }

    @Override public List<String> list(String endpoint) throws Exception {
        return ParquetFiles.files(ParquetFiles.directory(endpoint));
    }

    @Override public boolean supportsScopedSelect() { return true; }

    @Override public boolean selectableFile(String file) { return ParquetFiles.fileIdentifier(file); }

    @Override public Preview preview(String endpoint, String name, int maxRows) throws Exception {
        if (!selectableFile(name)) throw new IllegalArgumentException("PARQUET_WORKSPACE_INDEX_REQUIRED");
        return select(endpoint, name, "SELECT * FROM \"" + name + "\" LIMIT " + maxRows, maxRows);
    }

    @Override public Preview select(String endpoint, String name, String boundedStatement, int maxRows) throws Exception {
        var file = ParquetFiles.file(ParquetFiles.directory(endpoint), name);
        ParquetFiles.checkFileSize(file);
        try (var engine = ParquetFiles.engine(); var statement = engine.createStatement()) {
            statement.execute("CREATE TEMP TABLE \"" + name + "\" AS SELECT * FROM read_parquet("
                    + ParquetFiles.literal(file) + ")");
            statement.execute("SET enable_external_access=false");
            try (var query = statement.executeQuery(boundedStatement)) {
                var columns = new ArrayList<String>();
                var metadata = query.getMetaData();
                for (int index = 1; index <= metadata.getColumnCount(); index++)
                    columns.add(metadata.getColumnLabel(index));
                var rows = new ArrayList<List<String>>();
                while (rows.size() < maxRows && query.next()) {
                    var row = new ArrayList<String>();
                    for (int index = 1; index <= columns.size(); index++) {
                        String value = query.getString(index);
                        row.add(value == null || value.length() <= WORKSPACE_CELL_LIMIT
                                ? value : value.substring(0, WORKSPACE_CELL_LIMIT));
                    }
                    rows.add(Collections.unmodifiableList(row));
                }
                return new Preview(List.copyOf(columns), List.copyOf(rows));
            }
        }
    }

    @Override public String sourceObjectKind() { return "PARQUET FILE"; }

    @Override public ProjectionKind projectionKind(TableSchema table) {
        return ParquetSnapshotSink.documentTable(table) ? ProjectionKind.DOCUMENT_COLUMNS : ProjectionKind.RELATIONAL_COLUMNS;
    }

    @Override public String outputName(SinkSettings settings, TableSchema table) {
        return ParquetSnapshotSink.filename(settings.mappings().values().iterator().next(), table);
    }

    @Override public void validateTable(SinkSettings settings, TableSchema table) { ParquetSnapshotSink.validateTable(table); }

    @Override public SourceAdapter openSource(SourceSettings settings) throws Exception {
        return new ParquetSnapshotSource(settings);
    }

    @Override public SinkAdapter openSink(SinkSettings settings, PublicationStore store) throws Exception {
        return new ParquetSnapshotSink(settings, store);
    }
}
