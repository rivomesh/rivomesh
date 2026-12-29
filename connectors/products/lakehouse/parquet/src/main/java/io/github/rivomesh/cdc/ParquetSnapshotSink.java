package io.github.rivomesh.cdc;

import io.github.rivomesh.api.SnapshotFileProvider;

import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Publishes a complete Parquet file with an atomic no-replace link. */
public final class ParquetSnapshotSink implements SinkAdapter {
    private final SnapshotFileProvider.SinkSettings settings;
    private final PublicationStore store;
    private final String prefix;
    private final String owner;
    private Path root;
    private Path control;

    ParquetSnapshotSink(SnapshotFileProvider.SinkSettings settings, PublicationStore store) throws Exception {
        this.settings = settings;
        this.store = store;
        prefix = settings.mappings().values().iterator().next();
        owner = hash(store.pipelineId(), store.generation(), settings.subscriptionId(), settings.fingerprint());
    }

    public static boolean prefix(String value) { return value != null && value.matches("[a-z][a-z0-9]{0,30}"); }

    public static boolean documentTable(TableSchema table) {
        return List.of("record_id").equals(table.primaryKey) && table.columns.size() == 2
                && table.columns.stream().anyMatch(c -> c.name.equals("record_id") && c.type == TableSchema.Type.STRING)
                && table.columns.stream().anyMatch(c -> c.name.equals("document") && c.type == TableSchema.Type.JSON && !c.nullable);
    }

    public static void validateTable(TableSchema table) {
        if (!table.name.matches("[a-z][a-z0-9_]{0,30}"))
            throw new IllegalArgumentException("PARQUET_TARGET_TABLE_NAME_INVALID");
        if (!documentTable(table) && !table.properties.containsKey(ParquetOriginal.DIGEST)) ParquetRelationalRows.validate(table);
    }

    @Override public String id() { return settings.subscriptionId(); }
    @Override public boolean includes(TableSchema schema) { return settings.mappings().containsKey(schema.database); }
    @Override public Consistency consistency() { return Consistency.BATCH_PUBLICATION; }
    @Override public Checkpoint checkpoint() throws Exception { return store.checkpoint(); }

    @Override public Checkpoint activate(long epoch) throws Exception {
        var cp = store.activate(epoch);
        if (cp.sequence != 0) throw blocked("PARQUET_SNAPSHOT_ONLY");
        root = ParquetFiles.directory(settings.endpoint());
        control = root.resolve(".rivo_parquet_" + prefix);
        String pinned = store.progress();
        if (!Files.exists(control, LinkOption.NOFOLLOW_LINKS)) {
            if (pinned != null) throw blocked("PARQUET_TARGET_IDENTITY_CHANGED");
            try { Files.createDirectory(control); }
            catch (FileAlreadyExistsException ignored) { /* Verify the existing owner below. */ }
        }
        if (!Files.isDirectory(control, LinkOption.NOFOLLOW_LINKS)) throw blocked("PARQUET_TARGET_NAMESPACE_IN_USE");
        Path marker = control.resolve("owner");
        if (!Files.exists(marker, LinkOption.NOFOLLOW_LINKS) && pinned == null)
            writeOnce(marker, owner + ":" + UUID.randomUUID(), false);
        String value = read(marker, 128);
        if (value == null || !value.matches(owner + ":[a-f0-9-]{36}")) throw blocked("PARQUET_TARGET_NAMESPACE_IN_USE");
        String physical = "PARQUET_DOCS_V1:" + hash(root.toRealPath().toString()) + ":" + value;
        if (pinned != null && !pinned.equals(physical)) throw blocked("PARQUET_TARGET_IDENTITY_CHANGED");
        store.identity(epoch, physical);
        if (pinned == null) store.progress(epoch, null, physical);
        return cp;
    }

    @Override public void prepare(long epoch, TableSchema schema) throws Exception {
        store.check(epoch);
        validateTable(schema);
        Path destination = destination(schema);
        if (Files.exists(destination, LinkOption.NOFOLLOW_LINKS)
                && !Files.isRegularFile(control.resolve(hash(schema.id, "seal")), LinkOption.NOFOLLOW_LINKS))
            throw blocked("PARQUET_TARGET_FILE_EXISTS");
        store.schemaPrepared(epoch, schema);
    }

    @Override public SnapshotCheckpoint beginSnapshot(long epoch, TableSchema schema, Journal.SnapshotState snapshot) throws Exception {
        store.check(epoch);
        requireManifest(schema, snapshot);
        var cp = store.snapshot(schema.id);
        if (cp == null) {
            store.begin(epoch, schema, snapshot);
            cp = store.snapshot(schema.id);
        }
        if (!snapshot.snapshotId.equals(cp.snapshotId)) throw blocked("PARQUET_TARGET_MANIFEST_CHANGED");
        if (cp.nextPart > 0 && !Files.isRegularFile(part(schema, snapshot.snapshotId, cp.nextPart - 1), LinkOption.NOFOLLOW_LINKS))
            throw blocked("PARQUET_TARGET_PART_MISSING");
        return cp;
    }

    @Override public void snapshotPart(long epoch, TableSchema schema, String snapshot, Journal.SnapshotPart part) throws Exception {
        store.check(epoch);
        var cp = store.snapshot(schema.id);
        if (cp == null || !snapshot.equals(cp.snapshotId) || !"BUILDING".equals(cp.state)
                || part == null || part.rows == null || part.rows.isEmpty() || part.part != cp.nextPart)
            throw blocked("PARQUET_TARGET_PART_INVALID");
        String data = Codec.encode(part.rows);
        if (data.getBytes(StandardCharsets.UTF_8).length > ParquetFiles.MAX_FILE_BYTES)
            throw blocked("PARQUET_TARGET_PART_LIMIT");
        writeOnce(part(schema, snapshot, part.part), data, true);
        store.part(epoch, schema, snapshot, part.part, part.rows.size(), Codec.sha256(data));
    }

    @Override public void finishSnapshot(long epoch, TableSchema schema, Journal.SnapshotState snapshot) throws Exception {
        store.check(epoch);
        requireManifest(schema, snapshot);
        var cp = store.snapshot(schema.id);
        if (cp == null || !snapshot.snapshotId.equals(cp.snapshotId) || cp.nextPart != snapshot.nextPart || cp.rows != snapshot.rows)
            throw blocked("PARQUET_TARGET_MANIFEST_CHANGED");
        Path output = destination(schema), seal = control.resolve(hash(schema.id, "seal"));
        Path staged = control.resolve(hash(schema.id, snapshot.snapshotId, "parquet"));
        String manifest = hash(snapshot.snapshotId, snapshot.rows, snapshot.nextPart);
        String prior = read(seal, 256);
        if (prior == null) {
            if ("COMPLETE".equals(cp.state) || Files.exists(output, LinkOption.NOFOLLOW_LINKS))
                throw blocked("PARQUET_TARGET_FILE_EXISTS");
            if (!Files.exists(staged, LinkOption.NOFOLLOW_LINKS)) buildFile(schema, snapshot, staged);
            prior = manifest + ":" + ParquetFiles.digest(staged);
            writeOnce(seal, prior, true);
        }
        if (!prior.matches(manifest + ":[a-f0-9]{64}")) throw blocked("PARQUET_TARGET_MANIFEST_CHANGED");
        String digest = prior.split(":", 2)[1];
        if (!Files.exists(output, LinkOption.NOFOLLOW_LINKS)) {
            if ("COMPLETE".equals(cp.state) || !digest.equals(ParquetFiles.digest(staged)))
                throw blocked("PARQUET_TARGET_FILE_CHANGED");
            store.check(epoch);
            try { ParquetFiles.link(output, staged); }
            catch (FileAlreadyExistsException ignored) { /* Verify the existing publication below. */ }
        }
        if (!digest.equals(ParquetFiles.digest(output)) || !Files.isSameFile(staged, output))
            throw blocked("PARQUET_TARGET_FILE_CHANGED");
        if (!"COMPLETE".equals(cp.state)) store.finish(epoch, schema, snapshot);
    }

    private void buildFile(TableSchema table, Journal.SnapshotState snapshot, Path output) throws Exception {
        Path temporary = Files.createTempFile(control, ".publish_", ".parquet");
        try (var db = ParquetFiles.engine(); var ddl = db.createStatement()) {
            if (table.properties.containsKey(ParquetOriginal.DIGEST)) {
                ParquetOriginal.assemble(i->read(part(table,snapshot.snapshotId,i),ParquetFiles.MAX_FILE_BYTES),
                        snapshot,temporary,table.properties.get(ParquetOriginal.DIGEST));
                ParquetFiles.force(temporary);
                ParquetFiles.link(output,temporary);
                return;
            }
            if (!documentTable(table)) {
                buildRelational(table, snapshot, db, temporary);
                ParquetFiles.force(temporary);
                ParquetFiles.link(output, temporary);
                return;
            }
            ddl.execute("CREATE TABLE documents (record_id VARCHAR PRIMARY KEY, \"document\" VARCHAR NOT NULL)");
            long bytes = 0, rows = 0;
            int id = table.column("record_id"), document = table.column("document");
            try (var insert = db.prepareStatement("INSERT INTO documents VALUES (?,?)")) {
                for (int sequence = 0; sequence < snapshot.nextPart; sequence++) {
                    String part = read(part(table, snapshot.snapshotId, sequence), ParquetFiles.MAX_FILE_BYTES);
                    if (part == null) throw blocked("PARQUET_TARGET_PART_MISSING");
                    bytes += part.getBytes(StandardCharsets.UTF_8).length;
                    if (bytes > ParquetFiles.MAX_FILE_BYTES) throw blocked("PARQUET_FILE_LIMIT");
                    for (var row : Codec.JSON.readTree(part)) {
                        String key = row.get(id).path("value").textValue();
                        String json = row.get(document).path("value").textValue();
                        ParquetFiles.document(key, json);
                        insert.setString(1, key);
                        insert.setString(2, json);
                        insert.addBatch();
                        rows++;
                    }
                    insert.executeBatch();
                }
            }
            if (rows != snapshot.rows) throw blocked("PARQUET_TARGET_MANIFEST_CHANGED");
            ddl.execute("COPY (SELECT record_id, \"document\" FROM documents ORDER BY record_id) TO "
                    + ParquetFiles.literal(temporary) + " (FORMAT parquet, COMPRESSION zstd)");
            ParquetFiles.force(temporary);
            ParquetFiles.link(output, temporary);
        } catch (FileAlreadyExistsException ignored) {
            // A contender's sealed file is verified by its checksum before publication.
        } finally { Files.deleteIfExists(temporary); }
    }

    private void buildRelational(TableSchema table, Journal.SnapshotState snapshot,
                                 java.sql.Connection db, Path output) throws Exception {
        try (var writer = new ParquetRelationalRows(db, table)) {
            long bytes = 0;
            long rows = 0;
            for (int index = 0; index < snapshot.nextPart; index++) {
                String data = read(part(table, snapshot.snapshotId, index), ParquetFiles.MAX_FILE_BYTES);
                if (data == null) throw blocked("PARQUET_TARGET_PART_MISSING");
                bytes += data.getBytes(StandardCharsets.UTF_8).length;
                if (bytes > ParquetFiles.MAX_FILE_BYTES) throw blocked("PARQUET_FILE_LIMIT");
                rows += writer.append(data);
            }
            if (rows != snapshot.rows) throw blocked("PARQUET_TARGET_MANIFEST_CHANGED");
            writer.export(output);
        }
    }

    static String filename(String prefix, TableSchema schema) { return prefix + "__" + schema.name + ".parquet"; }

    private Path destination(TableSchema schema) { return root.resolve(filename(prefix, schema)); }
    private Path part(TableSchema table, String snapshot, int sequence) { return control.resolve(hash(table.id, snapshot, sequence)); }

    private static String read(Path path, long limit) throws Exception {
        if (!Files.exists(path, LinkOption.NOFOLLOW_LINKS)) return null;
        if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS) || Files.size(path) > limit)
            throw blocked("PARQUET_TARGET_FILE_CHANGED");
        try (var input = Files.newInputStream(path, LinkOption.NOFOLLOW_LINKS)) {
            byte[] bytes = input.readNBytes((int) limit + 1);
            if (bytes.length > limit) throw blocked("PARQUET_TARGET_FILE_CHANGED");
            return new String(bytes, StandardCharsets.UTF_8);
        }
    }

    private static void writeOnce(Path path, String value, boolean requireIdentical) throws Exception {
        try { ParquetFiles.durablyWrite(path, value); }
        catch (FileAlreadyExistsException alreadyWritten) {
            if (requireIdentical && !value.equals(read(path, ParquetFiles.MAX_FILE_BYTES)))
                throw blocked("PARQUET_TARGET_RECEIPT_CHANGED");
        }
    }

    private static void requireManifest(TableSchema table, Journal.SnapshotState state) {
        if (state == null || !table.id.equals(state.tableId) || state.schemaVersion != table.version
                || state.snapshotId == null || !"COMPLETE".equals(state.state))
            throw blocked("PARQUET_TARGET_MANIFEST_CHANGED");
    }

    private static String hash(Object... parts) { return Codec.sha256(Codec.encode(List.of(parts))); }
    private static IllegalStateException blocked(String code) { return new IllegalStateException(code); }
    @Override public void apply(long epoch, long sequence, SourceTransaction transaction) {
        throw new UnsupportedOperationException("PARQUET_SNAPSHOT_ONLY");
    }
    @Override public Map<String, Object> diagnostics() { return Map.of("id", id(), "consistency", consistency().name()); }
    @Override public void close() { }
}
