package io.github.rivomesh.example.csv;

import io.github.rivomesh.api.SnapshotFileProvider;
import io.github.rivomesh.cdc.PublicationStore;
import io.github.rivomesh.cdc.SinkAdapter;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;

/** Local mounted UTF-8 CSV full snapshots. */
public final class CsvSnapshotProvider implements SnapshotFileProvider, SnapshotFileProvider.Inspector {
    static final String PRODUCT = "CSV";
    static final String NAMESPACE = "csv";
    static final String PROFILE = "CSV_UTF8_V1";
    static final String ROOT_ENV = "RIVOMESH_CSV_ROOT";

    @Override public Profile profile() {
        return new Profile(PRODUCT, "CSV", PROFILE, NAMESPACE, ROOT_ENV,
                "csv://local/dataset", "META-INF/rivomesh/csv/logo.png");
    }

    @Override public java.util.Set<String> snapshotPeers(Role role) { return java.util.Set.of("POSTGRESQL",PRODUCT); }

    @Override public boolean verified(Role role) {
        return role == Role.SOURCE || role == Role.SINK;
    }

    @Override public void validateConnection(String endpoint) {
        MountedCsv.dataset(endpoint);
    }

    @Override public String preferredPreviewNode(String endpoint) {
        return MountedCsv.preferredPreviewNode(endpoint);
    }

    @Override public void validateSource(SourceSettings settings) {
        validateConnection(settings.endpoint());
        if (settings.clusterId() == null || !settings.clusterId().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                || settings.files().isEmpty()
                || settings.files().stream().anyMatch(name -> !MountedCsv.identifier(name))
                || settings.files().stream().distinct().count() != settings.files().size())
            throw new IllegalArgumentException("SNAPSHOT_FILE_SOURCE_CONFIGURATION_INVALID");
    }

    @Override public void validateSink(SinkSettings settings) {
        validateConnection(settings.endpoint());
        if (settings.mappings().size() != 1 || !settings.mappings().values().iterator().next().matches("[a-z][a-z0-9_]{0,30}"))
            throw new IllegalArgumentException("SNAPSHOT_FILE_TARGET_CONFIGURATION_INVALID");
    }

    @Override public String probe(String endpoint, Role role) throws Exception {
        var directory = MountedCsv.directory(endpoint);
        boolean accessible = role == Role.SINK ? Files.isWritable(directory.path()) : Files.isReadable(directory.path());
        if (!accessible) throw MountedCsv.blocked("SNAPSHOT_FILE_DATASET_NOT_ACCESSIBLE");
        return PROFILE;
    }

    @Override public List<String> list(String endpoint) throws Exception {
        return MountedCsv.list(MountedCsv.directory(endpoint));
    }

    @Override public Description describe(String endpoint, String name) throws Exception {
        var root = MountedCsv.directory(endpoint);
        var data = MountedCsv.read(MountedCsv.file(root,name));
        try (var reader = CsvFormat.reader(data)) {
            var fields = reader.header().stream().map(column -> new Field(column,"UTF-8")).toList();
            root.check();
            return new Description(io.github.rivomesh.cdc.Codec.sha256(data), data.length, null, fields);
        }
    }

    @Override public Preview preview(String endpoint, String file, int maxRows) throws Exception {
        if (maxRows < 1 || maxRows > 1000) throw new IllegalArgumentException("SNAPSHOT_FILE_PREVIEW_LIMIT");
        var directory = MountedCsv.directory(endpoint);
        try (var reader = CsvFormat.reader(MountedCsv.read(MountedCsv.file(directory, file)))) {
            List<String> columns = reader.header();
            var rows = new ArrayList<List<String>>();
            while (rows.size() < maxRows) {
                var row = reader.row(columns.size());
                if (row == null) break;
                rows.add(row);
            }
            directory.check();
            return new Preview(columns, List.copyOf(rows));
        }
    }

    @Override public String outputName(SinkSettings settings, TableSchema table) {
        validateTable(settings, table);
        return prefix(settings) + "__" + table.name + ".csv";
    }

    @Override public void validateTable(SinkSettings settings, TableSchema table) {
        validateSink(settings);
        table.validate();
        if (!settings.mappings().containsKey(table.database) || !MountedCsv.identifier(table.name)
                || !MountedCsv.identifier(prefix(settings) + "__" + table.name))
            throw new IllegalArgumentException("SNAPSHOT_FILE_TARGET_TABLE_INVALID");
        if (table.primaryKey.size() != 1)
            throw new IllegalArgumentException("SNAPSHOT_FILE_TARGET_PRIMARY_KEY_REQUIRED");
        CsvFormat.validateHeader(table.columns.stream().map(column -> column.name).toList());
    }

    static String prefix(SinkSettings settings) {
        return settings.mappings().values().iterator().next();
    }

    static List<Integer> columnOrder(TableSchema table) {
        int key = table.column(table.primaryKey.getFirst());
        var order = new ArrayList<Integer>();
        order.add(key);
        IntStream.range(0, table.columns.size()).filter(index -> index != key).forEach(order::add);
        return List.copyOf(order);
    }

    @Override public SourceAdapter openSource(SourceSettings settings) throws Exception {
        validateSource(settings);
        return new CsvSnapshotSource(settings);
    }

    @Override public SinkAdapter openSink(SinkSettings settings, PublicationStore store) throws Exception {
        validateSink(settings);
        return new CsvSnapshotSink(this, settings, store);
    }
}
