package io.github.rivomesh;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.JdbcJournal;

import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicBoolean;

/** Interrupt after source journal durability, then verify the original cut in another JVM. */
public final class ExternalDatabaseSourceCut {
    private record Cut(String fingerprint, String generation, String tableId, String snapshotId,
                       SourcePosition baseline, int nextPart, long rows) {}

    public static void main(String[] args) throws Exception {
        var config = PipelineConfig.load(Path.of(args[1]));
        var proof = Path.of(args[2]).toFile();
        switch (args[0]) {
            case "interrupt" -> {
                String tableId;
                try (var source = PipelineSources.open(config, "fixture")) {
                    tableId = source.discover().getFirst().id;
                }
                var interrupted = new AtomicBoolean();
                try (var engine = new PipelineEngine(config, (journal, lease) -> {
                    var snapshot = journal.snapshot("source", tableId);
                    if (snapshot != null && "COMPLETE".equals(snapshot.state)) {
                        interrupted.set(true);
                        throw new InterruptedException("fixture interruption after source snapshot journal commit");
                    }
                })) {
                    try { engine.run(); }
                    catch (InterruptedException expected) {
                        if (!interrupted.get()) throw expected;
                    }
                }
                if (!interrupted.get()) throw new AssertionError("fixture did not reach source snapshot durability");
                Model.JSON.writeValue(proof, inspect(config, tableId, false));
            }
            case "verify" -> {
                var expected = Model.JSON.readValue(proof, Cut.class);
                if (!expected.equals(inspect(config, expected.tableId(), true)))
                    throw new AssertionError("restart changed the original source checkpoint");
            }
            default -> throw new IllegalArgumentException("expected interrupt or verify");
        }
    }

    private static Cut inspect(PipelineConfig config, String tableId, boolean completed) throws Exception {
        try (var journal = new JdbcJournal(config.existingJournalSettings())) {
            var snapshot = journal.snapshot("source", tableId);
            if (snapshot == null || !"COMPLETE".equals(snapshot.state) || snapshot.rows != 1
                    || !config.effectiveSourceType().equals(snapshot.baseline.getSourceType()))
                throw new AssertionError("fixture source snapshot checkpoint is incomplete");
            if (completed && !journal.snapshotsComplete()) throw new AssertionError("target snapshot was not delivered");
            return new Cut(config.fingerprint(), (String) journal.status().get("generation"), tableId,
                    snapshot.snapshotId, snapshot.baseline, snapshot.nextPart, snapshot.rows);
        }
    }
}
