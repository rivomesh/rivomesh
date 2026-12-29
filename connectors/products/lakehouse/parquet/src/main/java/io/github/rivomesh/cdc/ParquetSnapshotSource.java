package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.SnapshotFileProvider;
import io.github.rivomesh.api.SourcePosition;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

final class ParquetSnapshotSource implements SourceAdapter {
    static final String TYPE = "PARQUET";
    static final String SCOPE = "parquet";
    private final boolean original;
    private final String clusterId;
    private final Path root;
    private final SourcePosition baseline;
    private final Map<String, String> files;

    ParquetSnapshotSource(SnapshotFileProvider.SourceSettings settings) throws Exception {
        original=settings.sameFormat();
        clusterId = settings.clusterId();
        root = ParquetFiles.directory(settings.endpoint());
        files = new java.util.TreeMap<>();
        for (String name : settings.files())
            files.put(name, ParquetFiles.digest(ParquetFiles.file(root, name)));
        baseline = new SourcePosition(ConnectorProtocol.SOURCE_POSITION.version(), TYPE, clusterId,
                Map.of("files", Codec.sha256(Codec.encode(files)), "dataset", ParquetFiles.dataset(settings.endpoint())));
    }

    @Override public List<TableSchema> discover() {
        var result = new ArrayList<TableSchema>();
        files.forEach((name, digest) -> {
            var table = new TableSchema();
            table.id = TableSchema.identity(clusterId, SCOPE, name);
            table.database = SCOPE;
            table.name = name;
            table.sourceEngine = TYPE;
            var id = new TableSchema.Column();
            id.name = "record_id"; id.type = TableSchema.Type.STRING; id.nullable = false;
            var doc = new TableSchema.Column();
            doc.name = "document"; doc.type = TableSchema.Type.JSON; doc.nullable = false;
            if(original){
                id.name="chunk_id";doc.name="data";doc.type=TableSchema.Type.BYTES;
                table.properties.put(ParquetOriginal.DIGEST,digest);
            }
            table.columns = List.of(id, doc);
            table.primaryKey.add(id.name);
            table.validate();
            result.add(table);
        });
        return List.copyOf(result);
    }

    @Override public Snapshot snapshot(TableSchema table) throws Exception {
        var path = ParquetFiles.file(root, table.name);
        if (!ParquetFiles.digest(path).equals(files.get(table.name))) throw new IllegalStateException("PARQUET_SOURCE_FILE_CHANGED");
        if(original) return ParquetOriginal.open(path,files.get(table.name),baseline);
        var db = ParquetFiles.engine();
        try {
            var sql = ParquetFiles.select(db, path);
            return new Scan(db, sql, sql.executeQuery(), path, files.get(table.name));
        } catch (Exception invalid) {
            try { db.close(); } catch (Exception close) { invalid.addSuppressed(close); }
            throw invalid;
        }
    }

    private final class Scan implements Snapshot {
        private final Connection db;
        private final PreparedStatement sql;
        private final ResultSet rows;
        private final Path file;
        private final String digest;
        private String id, document;
        private boolean end;

        Scan(Connection db, PreparedStatement sql, ResultSet rows, Path file, String digest) {
            this.db = db; this.sql = sql; this.rows = rows; this.file = file; this.digest = digest;
        }

        @Override public SourcePosition baseline() { return baseline; }

        @Override public List<List<Cell>> next(int maximumRows) throws Exception {
            var result = new ArrayList<List<Cell>>();
            int bytes = 0;
            while (!end && result.size() < maximumRows) {
                if (id == null) {
                    if (!rows.next()) {
                        if (!digest.equals(ParquetFiles.digest(file))) throw new IllegalStateException("PARQUET_SOURCE_FILE_CHANGED");
                        end = true;
                        break;
                    }
                    id = rows.getString(1);
                    document = rows.getString(2);
                    ParquetFiles.document(id, document);
                }
                int size = document.getBytes(StandardCharsets.UTF_8).length;
                if (bytes + size > 1024 * 1024) break;
                result.add(List.of(Cell.value(id), Cell.value(document)));
                bytes += size;
                id = null;
                document = null;
            }
            return result;
        }

        @Override public void close() throws Exception { try (db; sql; rows) { } }
    }

    @Override public String type() { return TYPE; }
    @Override public SourcePosition position() throws Exception { validateFailover(null, List.of()); return baseline; }
    @Override public boolean covers(SourcePosition captured, SourcePosition required) {
        return baseline.equals(captured) && baseline.equals(required);
    }
    @Override public boolean includes(SourcePosition position, String transactionId) { return false; }
    @Override public void requireSeparateDatabase(String driver, String url, String user, String password) { }
    @Override public void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        validateFailover(captured, dependencies);
    }
    @Override public void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        if (captured != null && !baseline.equals(captured) || dependencies.stream().anyMatch(value -> !baseline.equals(value)))
            throw new IllegalStateException("PARQUET_SOURCE_FILE_CHANGED");
        for (var file : files.entrySet()) if (!file.getValue().equals(ParquetFiles.digest(ParquetFiles.file(root, file.getKey()))))
            throw new IllegalStateException("PARQUET_SOURCE_FILE_CHANGED");
    }
    @Override public Stream stream(SourcePosition captured, Receiver receiver) {
        throw new UnsupportedOperationException("PARQUET_SOURCE_POSTGRESQL_FULL_REQUIRED");
    }
    @Override public void close() { }
}
