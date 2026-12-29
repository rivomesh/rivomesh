package io.github.rivomesh.cdc;

import io.github.rivomesh.api.SourcePosition;
import java.util.*;

/** One source identity and one schema per receiver. Reopen from the durable cursor on any failure. */
public final class LogDelivery {
    private final String product, origin, generation, table;
    private final int width, version;
    private final SourceAdapter.Receiver receiver;
    private SourcePosition checkpoint;
    private boolean failed;

    public LogDelivery(String product, String cluster, String identity, String generation, TableSchema schema,
                       SourceAdapter.Receiver receiver) {
        if (product.isBlank() || cluster.isBlank() || identity.isBlank() || generation.isBlank()
                || schema.id.isBlank() || schema.columns.isEmpty()) throw new IllegalArgumentException("LOG_IDENTITY_REQUIRED");
        this.product = product;
        this.origin = Codec.sha256(Codec.encode(List.of(product, cluster, identity, schema, generation)));
        this.generation = generation;
        this.table = schema.id;
        this.width = schema.columns.size();
        this.version = schema.version;
        this.receiver = Objects.requireNonNull(receiver);
    }
    public SourcePosition position(String restart, String commit) {
        return new SourcePosition(1, product, origin, Map.of("restart",restart,"commit",commit));
    }
    public String origin() { return origin; }
    public SourcePosition checkpoint() { return checkpoint; }

    public void resume(SourcePosition persisted) {
        if (failed || checkpoint != null || !position(persisted.getPayload().getOrDefault("restart",""),
                persisted.getPayload().getOrDefault("commit","")).equals(persisted))
            throw new IllegalStateException("LOG_IDENTITY_OR_RETENTION_GAP");
        checkpoint = persisted;
    }

    public record Row(Change.Operation operation, List<Cell> before, List<Cell> after) {}
    public void publish(String restart, String commit, List<Row> rows) throws Exception {
        if (failed || checkpoint == null || rows.isEmpty()) throw new IllegalStateException("LOG_REOPEN_REQUIRED");
        failed = true;
        var tx = new SourceTransaction();
        tx.id = origin + "/" + commit;
        tx.streamGeneration = generation;
        tx.position = position(restart,commit);
        for (Row row : rows) {
            var change = new Change();
            change.eventId = tx.id + "/" + tx.changes.size();
            change.tableId = table;
            change.schemaVersion = version;
            change.operation = row.operation();
            switch (row.operation()) {
                case INSERT -> { if (row.before()!=null) throw invalid(); }
                case DELETE -> { if (row.after()!=null) throw invalid(); }
                case UPDATE -> {}
                default -> throw invalid();
            }
            change.before = image(row.before());
            change.after = image(row.after());
            tx.changes.add(change);
        }
        tx.validate();
        receiver.committed(tx);
        checkpoint = tx.position;
        failed = false;
    }
    private static IllegalArgumentException invalid() { return new IllegalArgumentException("LOG_INVALID_IMAGE"); }
    private List<Cell> image(List<Cell> cells) {
        if (cells == null) return null;
        if (cells.size()!=width || cells.stream().anyMatch(c -> c==null || !c.present)) throw invalid();
        return cells.stream().map(c -> Cell.value(c.value)).toList();
    }
}
