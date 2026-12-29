package io.github.rivomesh.example.csv;

import io.github.rivomesh.api.SnapshotFileProvider;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.Journal;
import io.github.rivomesh.cdc.PublicationStore;
import io.github.rivomesh.cdc.SinkAdapter;
import io.github.rivomesh.cdc.SourceTransaction;
import io.github.rivomesh.cdc.TableSchema;

import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static io.github.rivomesh.example.csv.MountedCsv.MAX_FILE_BYTES;
import static io.github.rivomesh.example.csv.MountedCsv.blocked;

/** Stages immutable parts and exposes a complete file before committing the journal receipt. */
final class CsvSnapshotSink implements SinkAdapter {
    private static final int MAX_PART_HEADER_BYTES = 160;
    private final CsvSnapshotProvider provider;
    private final SnapshotFileProvider.SinkSettings settings;
    private final PublicationStore store;
    private final String prefix;
    private final String owner;
    private MountedCsv.Directory directory;
    private MountedCsv.Directory control;
    private String ownerMarker;

    CsvSnapshotSink(CsvSnapshotProvider provider, SnapshotFileProvider.SinkSettings settings, PublicationStore store)
            throws Exception {
        this.provider = provider;
        this.settings = settings;
        this.store = store;
        prefix = CsvSnapshotProvider.prefix(settings);
        owner = hash(store.pipelineId(), store.generation(), settings.subscriptionId(), settings.fingerprint());
    }

    @Override public String id() { return settings.subscriptionId(); }

    @Override public boolean includes(TableSchema table) { return settings.mappings().containsKey(table.database); }

    @Override public Consistency consistency() { return Consistency.BATCH_PUBLICATION; }

    @Override public Checkpoint checkpoint() throws Exception { return store.checkpoint(); }

    @Override public Checkpoint activate(long epoch) throws Exception {
        var checkpoint = store.activate(epoch);
        if (checkpoint.sequence != 0) throw blocked("SNAPSHOT_FILE_ONLY");
        directory = MountedCsv.directory(settings.endpoint());
        String controlName = ".rivo_csv_" + prefix;
        Path candidate = directory.path().resolve(controlName);
        String physical = store.progress();
        if (!MountedCsv.exists(candidate)) {
            if (physical != null) throw blocked("SNAPSHOT_FILE_TARGET_IDENTITY_CHANGED");
            try { Files.createDirectory(candidate); }
            catch (FileAlreadyExistsException ignored) { /* Validate the winner's owner marker below. */ }
        }
        control = MountedCsv.child(directory.path(), controlName);
        Path marker = control.path().resolve("owner");
        if (!MountedCsv.exists(marker) && physical == null) {
            String value = owner + ":" + UUID.randomUUID();
            store.check(epoch);
            MountedCsv.writeOnce(marker, value.getBytes(StandardCharsets.UTF_8), false);
        }
        ownerMarker = new String(MountedCsv.read(marker, 128), StandardCharsets.UTF_8);
        if (!ownerMarker.matches(owner + ":[a-f0-9-]{36}")) throw blocked("SNAPSHOT_FILE_TARGET_NAMESPACE_IN_USE");
        String observed = CsvSnapshotProvider.PROFILE + ":" + hash(directory.path().toString()) + ":" + ownerMarker;
        if (physical != null && !physical.equals(observed)) throw blocked("SNAPSHOT_FILE_TARGET_IDENTITY_CHANGED");
        MountedCsv.forceDirectory(directory.path());
        store.identity(epoch, observed);
        if (physical == null) store.progress(epoch, null, observed);
        return checkpoint;
    }

    @Override public void prepare(long epoch, TableSchema table) throws Exception {
        verifyOwner(epoch);
        provider.validateTable(settings, table);
        if (MountedCsv.exists(destination(table)) && !MountedCsv.exists(seal(table)))
            throw blocked("SNAPSHOT_FILE_TARGET_FILE_EXISTS");
        store.schemaPrepared(epoch, table);
    }

    @Override public SnapshotCheckpoint beginSnapshot(long epoch, TableSchema table, Journal.SnapshotState snapshot)
            throws Exception {
        verifyOwner(epoch);
        requireManifest(table, snapshot);
        var checkpoint = store.snapshot(table.id);
        if (checkpoint == null) {
            store.begin(epoch, table, snapshot);
            checkpoint = store.snapshot(table.id);
        }
        if (checkpoint == null || !snapshot.snapshotId.equals(checkpoint.snapshotId)
                || checkpoint.nextPart < 0 || checkpoint.nextPart > snapshot.nextPart || checkpoint.rows > snapshot.rows)
            throw blocked("SNAPSHOT_FILE_TARGET_MANIFEST_CHANGED");
        if (checkpoint.nextPart > 0 && !MountedCsv.exists(partPath(table, snapshot.snapshotId, checkpoint.nextPart - 1)))
            throw blocked("SNAPSHOT_FILE_TARGET_PART_MISSING");
        return checkpoint;
    }

    @Override public void snapshotPart(long epoch, TableSchema table, String snapshotId, Journal.SnapshotPart part)
            throws Exception {
        verifyOwner(epoch);
        var checkpoint = store.snapshot(table.id);
        if (checkpoint == null || !snapshotId.equals(checkpoint.snapshotId) || !"BUILDING".equals(checkpoint.state)
                || part == null || part.rows == null || part.rows.isEmpty()
                || part.part < 0 || (part.part != checkpoint.nextPart && part.part != checkpoint.nextPart - 1))
            throw blocked("SNAPSHOT_FILE_TARGET_PART_INVALID");
        var order = CsvSnapshotProvider.columnOrder(table);
        var bytes = new ByteArrayOutputStream();
        for (var row : part.rows) {
            if (row == null || order.size() != row.size()) throw blocked("SNAPSHOT_FILE_TARGET_PART_INVALID");
            var values = new ArrayList<String>(order.size());
            for (int column : order) {
                var cell = row.get(column);
                if (cell == null || !cell.present) throw blocked("SNAPSHOT_FILE_TARGET_PART_INVALID");
                values.add(cell.value);
            }
            byte[] encoded = CsvFormat.encodeRow(values);
            if ((long) bytes.size() + encoded.length + MAX_PART_HEADER_BYTES > MAX_FILE_BYTES)
                throw blocked("SNAPSHOT_FILE_FILE_LIMIT");
            bytes.writeBytes(encoded);
        }
        byte[] data = bytes.toByteArray();
        String digest = Codec.sha256(data);
        String binding = hash(table.id, snapshotId, part.part);
        byte[] header = (binding + ":" + part.rows.size() + ":" + digest + "\n").getBytes(StandardCharsets.UTF_8);
        byte[] receipt = Arrays.copyOf(header, header.length + data.length);
        System.arraycopy(data, 0, receipt, header.length, data.length);
        Path staged = partPath(table, snapshotId, part.part);
        if (part.part < checkpoint.nextPart && !MountedCsv.exists(staged))
            throw blocked("SNAPSHOT_FILE_TARGET_PART_MISSING");
        MountedCsv.writeOnce(staged, receipt, true);
        store.part(epoch, table, snapshotId, part.part, part.rows.size(), Codec.sha256(receipt));
    }

    @Override public void finishSnapshot(long epoch, TableSchema table, Journal.SnapshotState snapshot) throws Exception {
        verifyOwner(epoch);
        requireManifest(table, snapshot);
        var checkpoint = store.snapshot(table.id);
        if (checkpoint == null || !snapshot.snapshotId.equals(checkpoint.snapshotId)
                || checkpoint.nextPart != snapshot.nextPart || checkpoint.rows != snapshot.rows)
            throw blocked("SNAPSHOT_FILE_TARGET_MANIFEST_CHANGED");
        boolean complete = "COMPLETE".equals(checkpoint.state);
        Path published = destination(table);
        Path seal = seal(table);
        Path staged = control.path().resolve(hash(table.id, snapshot.snapshotId) + ".staged");
        String manifest = hash(table.id, snapshot.snapshotId, snapshot.schemaVersion, snapshot.rows, snapshot.nextPart);
        String receipt;
        if (MountedCsv.exists(seal)) {
            receipt = new String(MountedCsv.read(seal, 129), StandardCharsets.UTF_8);
        } else {
            if (complete || MountedCsv.exists(published)) throw blocked("SNAPSHOT_FILE_TARGET_FILE_EXISTS");
            receipt = manifest + ":" + assemble(table, snapshot, staged);
            verifyOwner(epoch);
            MountedCsv.writeOnce(seal, receipt.getBytes(StandardCharsets.UTF_8), true);
        }
        if (!receipt.matches(manifest + ":[a-f0-9]{64}")) throw blocked("SNAPSHOT_FILE_TARGET_MANIFEST_CHANGED");
        String digest = receipt.substring(manifest.length() + 1);
        requireDigest(staged, digest);
        if (!MountedCsv.exists(published)) {
            if (complete) throw blocked("SNAPSHOT_FILE_TARGET_FILE_CHANGED");
            verifyOwner(epoch);
            try { MountedCsv.link(published, staged); }
            catch (FileAlreadyExistsException ignored) { /* Validate the winner against the same seal. */ }
        }
        requireDigest(published, digest);
        if (!Files.isSameFile(staged, published)) throw blocked("SNAPSHOT_FILE_TARGET_FILE_CHANGED");
        MountedCsv.forceDirectory(directory.path());
        if (!complete) store.finish(epoch, table, snapshot);
    }

    private String assemble(TableSchema table, Journal.SnapshotState snapshot, Path staged) throws Exception {
        var columns = CsvSnapshotProvider.columnOrder(table).stream().map(index -> table.columns.get(index).name).toList();
        Path temporary = Files.createTempFile(control.path(), ".csv-assemble-", ".tmp");
        try {
            byte[] header = CsvFormat.header(columns);
            long rows = 0;
            boolean bom="true".equals(table.properties.get("csv.bom"));
            long bytes = header.length+(bom?3:0);
            try (OutputStream writer = Files.newOutputStream(temporary)) {
                if (bom) writer.write(new byte[]{(byte)0xef,(byte)0xbb,(byte)0xbf});
                writer.write(header);
                for (int part = 0; part < snapshot.nextPart; part++) {
                    byte[] receipt = MountedCsv.read(partPath(table, snapshot.snapshotId, part));
                    int end = headerEnd(receipt);
                    String details = new String(receipt, 0, end, StandardCharsets.UTF_8);
                    String binding = hash(table.id, snapshot.snapshotId, part);
                    if (!details.matches(binding + ":[1-9][0-9]{0,8}:[a-f0-9]{64}"))
                        throw blocked("SNAPSHOT_FILE_TARGET_RECEIPT_CHANGED");
                    int countEnd = details.indexOf(':', binding.length() + 1);
                    int count = Integer.parseInt(details.substring(binding.length() + 1, countEnd));
                    byte[] csv = Arrays.copyOfRange(receipt, end + 1, receipt.length);
                    if (!details.substring(countEnd + 1).equals(Codec.sha256(csv)))
                        throw blocked("SNAPSHOT_FILE_TARGET_RECEIPT_CHANGED");
                    rows += count;
                    bytes += csv.length;
                    if (bytes > MAX_FILE_BYTES) throw blocked("SNAPSHOT_FILE_FILE_LIMIT");
                    writer.write(csv);
                }
            }
            if (rows != snapshot.rows) throw blocked("SNAPSHOT_FILE_TARGET_MANIFEST_CHANGED");
            MountedCsv.force(temporary);
            String digest = MountedCsv.digest(temporary);
            try { MountedCsv.link(staged, temporary); }
            catch (FileAlreadyExistsException ignored) { requireDigest(staged, digest); }
            return digest;
        } finally { Files.deleteIfExists(temporary); }
    }

    private static int headerEnd(byte[] bytes) {
        for (int index = 0; index < Math.min(bytes.length, MAX_PART_HEADER_BYTES); index++)
            if (bytes[index] == '\n') return index;
        throw blocked("SNAPSHOT_FILE_TARGET_RECEIPT_CHANGED");
    }

    private static void requireManifest(TableSchema table, Journal.SnapshotState snapshot) {
        if (snapshot == null || !table.id.equals(snapshot.tableId) || snapshot.schemaVersion != table.version
                || snapshot.snapshotId == null || !"COMPLETE".equals(snapshot.state))
            throw blocked("SNAPSHOT_FILE_TARGET_MANIFEST_CHANGED");
        if (snapshot.rows > CsvFormat.MAX_RECORDS) throw blocked("CSV_RECORD_LIMIT");
    }

    private void verifyOwner(long epoch) throws Exception {
        store.check(epoch);
        directory.check();
        control.check();
        Path marker = control.path().resolve("owner");
        if (!ownerMarker.equals(new String(MountedCsv.read(marker, 128), StandardCharsets.UTF_8)))
            throw blocked("SNAPSHOT_FILE_TARGET_IDENTITY_CHANGED");
    }

    private static void requireDigest(Path file, String digest) throws Exception {
        if (!MountedCsv.exists(file) || !digest.equals(MountedCsv.digest(file)))
            throw blocked("SNAPSHOT_FILE_TARGET_FILE_CHANGED");
    }

    private Path destination(TableSchema table) { return directory.path().resolve(provider.outputName(settings, table)); }

    private Path seal(TableSchema table) { return control.path().resolve(hash(table.id) + ".seal"); }

    private Path partPath(TableSchema table, String snapshot, int part) {
        return control.path().resolve(hash(table.id, snapshot, part) + ".part");
    }

    private static String hash(Object... parts) { return Codec.sha256(Codec.encode(List.of(parts))); }

    @Override public void apply(long epoch, long sequence, SourceTransaction transaction) {
        throw new UnsupportedOperationException("SNAPSHOT_FILE_ONLY");
    }

    @Override public Map<String, Object> diagnostics() {
        return Map.of("id", id(), "profile", CsvSnapshotProvider.PROFILE, "consistency", consistency().name());
    }

    @Override public void close() {}
}
