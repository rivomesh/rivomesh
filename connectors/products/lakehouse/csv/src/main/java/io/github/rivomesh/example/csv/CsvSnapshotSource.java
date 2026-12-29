package io.github.rivomesh.example.csv;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.SnapshotFileProvider;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static io.github.rivomesh.example.csv.CsvSnapshotProvider.NAMESPACE;
import static io.github.rivomesh.example.csv.CsvSnapshotProvider.PRODUCT;
import static io.github.rivomesh.example.csv.MountedCsv.blocked;

final class CsvSnapshotSource implements SourceAdapter {
    private static final int MAX_BATCH_BYTES = 1024 * 1024;
    private final SnapshotFileProvider.SourceSettings settings;
    private final MountedCsv.Directory directory;
    private final Map<String, FileIdentity> files = new TreeMap<>();
    private final SourcePosition baseline;

    CsvSnapshotSource(SnapshotFileProvider.SourceSettings settings) throws Exception {
        this.settings = settings;
        directory = MountedCsv.directory(settings.endpoint());
        var digests = new TreeMap<String, String>();
        for (String name : settings.files()) {
            byte[] data = MountedCsv.read(MountedCsv.file(directory, name));
            try (var rows = CsvFormat.reader(data)) {
                List<String> columns = rows.header();
                var keys = new HashSet<String>();
                for (List<String> row; (row = rows.row(columns.size())) != null;) {
                    if (!keys.add(row.getFirst())) throw blocked("CSV_DUPLICATE_KEY");
                    if (keys.size() > CsvFormat.MAX_RECORDS) throw blocked("CSV_RECORD_LIMIT");
                }
                String digest = Codec.sha256(data);
                files.put(name, new FileIdentity(digest, columns, settings.sameFormat() && data.length>=3 && data[0]==(byte)0xef && data[1]==(byte)0xbb && data[2]==(byte)0xbf));
                digests.put(name, digest);
            }
        }
        baseline = new SourcePosition(ConnectorProtocol.SOURCE_POSITION.version(), PRODUCT, settings.clusterId(),
                Map.of("dataset", MountedCsv.dataset(settings.endpoint()), "manifest", Codec.sha256(Codec.encode(digests))));
    }

    @Override public List<TableSchema> discover() {
        var tables = new ArrayList<TableSchema>();
        files.forEach((name, file) -> {
            var table = new TableSchema();
            table.database = NAMESPACE;
            table.id = TableSchema.identity(settings.clusterId(), NAMESPACE, name);
            table.name = name;
            table.sourceEngine = PRODUCT;
            table.primaryKey.add(file.columns().getFirst());
            for (String nameInHeader : file.columns()) {
                var column = new TableSchema.Column();
                column.name = nameInHeader;
                column.type = TableSchema.Type.STRING;
                column.nullable = !column.name.equals(table.primaryKey.getFirst());
                table.columns.add(column);
            }
            if (file.bom()) table.properties.put("csv.bom","true");
            table.validate();
            tables.add(table);
        });
        return List.copyOf(tables);
    }

    @Override public Snapshot snapshot(TableSchema table) throws Exception {
        var file = files.get(table.name);
        if (file == null || !NAMESPACE.equals(table.database)
                || !file.columns().equals(table.columns.stream().map(column -> column.name).toList()))
            throw blocked("SNAPSHOT_FILE_SOURCE_MANIFEST_CHANGED");
        byte[] data = MountedCsv.read(MountedCsv.file(directory, table.name));
        if (!file.digest().equals(Codec.sha256(data))) throw blocked("SNAPSHOT_FILE_SOURCE_FILE_CHANGED");
        var rows = CsvFormat.reader(data);
        try {
            if (!file.columns().equals(rows.header())) throw blocked("SNAPSHOT_FILE_SOURCE_MANIFEST_CHANGED");
            return new Scan(table.name, file, rows);
        } catch (Exception invalid) {
            try { rows.close(); } catch (Exception closing) { invalid.addSuppressed(closing); }
            throw invalid;
        }
    }

    private void verifyFile(String name, FileIdentity file) throws Exception {
        if (!file.digest().equals(MountedCsv.digest(MountedCsv.file(directory, name))))
            throw blocked("SNAPSHOT_FILE_SOURCE_FILE_CHANGED");
    }

    private record FileIdentity(String digest, List<String> columns, boolean bom) {}

    private final class Scan implements Snapshot {
        private final String name;
        private final FileIdentity file;
        private final CsvFormat.Records rows;
        private List<String> pending;
        private boolean end;

        Scan(String name, FileIdentity file, CsvFormat.Records rows) {
            this.name = name;
            this.file = file;
            this.rows = rows;
        }

        @Override public SourcePosition baseline() { return baseline; }

        @Override public List<List<Cell>> next(int maximumRows) throws Exception {
            if (maximumRows < 1) throw new IllegalArgumentException("SNAPSHOT_FILE_SOURCE_BATCH_INVALID");
            var batch = new ArrayList<List<Cell>>();
            int bytes = 0;
            while (!end && batch.size() < maximumRows) {
                if (pending == null) pending = rows.row(file.columns().size());
                if (pending == null) {
                    verifyFile(name, file);
                    end = true;
                    break;
                }
                int size = 0;
                for (String value : pending) {
                    size += 32;
                    if (value != null) size += 2 * value.getBytes(StandardCharsets.UTF_8).length;
                }
                if (!batch.isEmpty() && bytes + size > MAX_BATCH_BYTES) break;
                batch.add(pending.stream().map(Cell::value).toList());
                bytes += size;
                pending = null;
            }
            return List.copyOf(batch);
        }

        @Override public void close() throws Exception { rows.close(); }
    }

    @Override public String type() { return PRODUCT; }

    @Override public SourcePosition position() throws Exception {
        validateFailover(null, List.of());
        return baseline;
    }

    @Override public boolean covers(SourcePosition captured, SourcePosition required) {
        return baseline.equals(captured) && baseline.equals(required);
    }

    @Override public boolean includes(SourcePosition position, String transactionId) { return false; }

    @Override public void requireSeparateDatabase(String driver, String url, String username, String password) {}

    @Override public void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        validateFailover(captured, dependencies);
    }

    @Override public void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        if (captured != null && !baseline.equals(captured) || dependencies.stream().anyMatch(value -> !baseline.equals(value)))
            throw blocked("SNAPSHOT_FILE_SOURCE_FILE_CHANGED");
        for (var file : files.entrySet()) verifyFile(file.getKey(), file.getValue());
    }

    @Override public Stream stream(SourcePosition captured, Receiver receiver) {
        throw new UnsupportedOperationException("SNAPSHOT_FILE_ONLY");
    }

    @Override public void close() {}
}
