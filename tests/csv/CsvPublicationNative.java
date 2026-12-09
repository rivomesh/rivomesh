package io.github.rivomesh;

import io.github.rivomesh.api.SnapshotFileProvider;
import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.JdbcJournal;
import io.github.rivomesh.cdc.JdbcPublicationStore;
import io.github.rivomesh.cdc.Journal;
import io.github.rivomesh.cdc.PublicationStore;
import io.github.rivomesh.cdc.SinkAdapter;
import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.cdc.SnapshotFiles;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Drive the actual file sink and durable receipt store across a process boundary. */
public final class CsvPublicationNative {
    private static final String INTERRUPTED = "fixture interrupted after CSV publication and before the journal receipt";
    private static final String BUILDING = "BUILDING";
    private static final String COMPLETE = "COMPLETE";

    public record Proof(String fingerprint, String generation, String tableId, String snapshotId,
                        int schemaVersion, long firstEpoch, String fileSha256) {}

    private CsvPublicationNative() {}

    public static void main(String[] args) throws Exception {
        String operation = args[0];
        var config = PipelineConfig.load(Path.of(args[1]));
        Path proofFile = Path.of(args[2]);
        var target = config.targets.getFirst();
        var provider = SnapshotFiles.require(target.productId()).provider();
        var fingerprint = config.fingerprint();
        var settings = new SnapshotFileProvider.SinkSettings(target.url, target.id, fingerprint, target.mappings);
        TableSchema table;
        try (var source = PipelineSources.open(config, "fixture")) {
            table = source.discover().getFirst();
        }
        var file = Path.of(System.getenv("RIVOMESH_CSV_ROOT"), "fixture", provider.outputName(settings, table));
        config.prepareLocalDirectory();
        try (var journal = new JdbcJournal(config.journalSettings())) {
            journal.initialize(fingerprint, null, config.subscribers());
            if ("interrupt".equals(operation)) {
                var proof = interrupt(provider, settings, journal, table, file);
                Files.writeString(proofFile, Codec.encode(proof));
            } else if ("resume".equals(operation)) {
                var proof = Codec.decode(Files.readString(proofFile), Proof.class);
                resume(provider, settings, journal, table, file, proof);
            } else {
                throw new IllegalArgumentException(operation);
            }
        }
    }

    private static Proof interrupt(SnapshotFileProvider provider, SnapshotFileProvider.SinkSettings settings,
                                   JdbcJournal journal, TableSchema table, Path file) throws Exception {
        var snapshot = snapshot(table.id, UUID.randomUUID().toString(), table.version);
        var lease = journal.claim("csv-interrupted", 60_000, settings.fingerprint());
        try {
            var store = new JdbcPublicationStore(journal, settings.subscriptionId(), lease);
            var interrupted = (PublicationStore) Proxy.newProxyInstance(PublicationStore.class.getClassLoader(),
                    new Class<?>[]{PublicationStore.class}, (proxy, method, arguments) -> {
                        if ("finish".equals(method.getName())) throw new IllegalStateException(INTERRUPTED);
                        try { return method.invoke(store, arguments); }
                        catch (InvocationTargetException failure) { throw failure.getCause(); }
                    });
            try (var sink = provider.openSink(settings, interrupted)) {
                sink.activate(lease.epoch);
                sink.prepare(lease.epoch, table);
                sink.beginSnapshot(lease.epoch, table, snapshot);
                for (int part = 0; part < snapshot.nextPart; part++) {
                    sink.snapshotPart(lease.epoch, table, snapshot.snapshotId, part(table, part));
                    if (Files.exists(file)) throw new AssertionError("CSV file visible before sealed publication");
                }
                try {
                    sink.finishSnapshot(lease.epoch, table, snapshot);
                    throw new AssertionError("fixture did not interrupt the receipt");
                } catch (IllegalStateException failure) {
                    if (!INTERRUPTED.equals(failure.getMessage())) throw failure;
                }
            }
            verifyReceipt(store.snapshot(table.id), snapshot, BUILDING);
            return new Proof(settings.fingerprint(), store.generation(), table.id, snapshot.snapshotId,
                    table.version, lease.epoch, Codec.sha256(Files.readAllBytes(file)));
        } finally {
            journal.release(lease);
        }
    }

    private static void resume(SnapshotFileProvider provider, SnapshotFileProvider.SinkSettings settings,
                               JdbcJournal journal, TableSchema table, Path file, Proof before) throws Exception {
        if (!settings.fingerprint().equals(before.fingerprint()) || !table.id.equals(before.tableId())
                || table.version != before.schemaVersion()) throw new AssertionError("configuration or schema changed");
        var snapshot = snapshot(before.tableId(), before.snapshotId(), before.schemaVersion());
        var lease = journal.claim("csv-recovered", 60_000, settings.fingerprint());
        try {
            var store = new JdbcPublicationStore(journal, settings.subscriptionId(), lease);
            verifyReceipt(store.snapshot(table.id), snapshot, BUILDING);
            if (lease.epoch <= before.firstEpoch() || !before.generation().equals(store.generation()))
                throw new AssertionError("worker lease or journal generation incompatible");
            try (var sink = provider.openSink(settings, store)) {
                sink.activate(lease.epoch);
                sink.prepare(lease.epoch, table);
                sink.beginSnapshot(lease.epoch, table, snapshot);
                sink.finishSnapshot(lease.epoch, table, snapshot);
            }
            verifyReceipt(store.snapshot(table.id), snapshot, COMPLETE);
            if (!before.fileSha256().equals(Codec.sha256(Files.readAllBytes(file))))
                throw new AssertionError("recovery replaced the published CSV content");
            System.out.println("CSV_PUBLICATION_RECEIPT_RECOVERED " + snapshot.snapshotId + " " + lease.epoch);
        } finally {
            journal.release(lease);
        }
    }

    private static Journal.SnapshotState snapshot(String table, String id, int version) {
        var state = new Journal.SnapshotState();
        state.tableId = table;
        state.snapshotId = id;
        state.schemaVersion = version;
        state.state = COMPLETE;
        state.nextPart = 2;
        state.rows = 2;
        return state;
    }

    private static Journal.SnapshotPart part(TableSchema table, int index) {
        var values = Map.of("id", Integer.toString(index + 1), "label", "publication " + index);
        var part = new Journal.SnapshotPart();
        part.part = index;
        part.rows = List.of(table.columns.stream().map(column -> Cell.value(values.get(column.name))).toList());
        return part;
    }

    private static void verifyReceipt(SinkAdapter.SnapshotCheckpoint receipt, Journal.SnapshotState snapshot, String state) {
        if (receipt == null || !state.equals(receipt.state) || !snapshot.snapshotId.equals(receipt.snapshotId)
                || receipt.nextPart != snapshot.nextPart || receipt.rows != snapshot.rows)
            throw new AssertionError("unexpected CSV publication receipt for " + state);
    }
}
