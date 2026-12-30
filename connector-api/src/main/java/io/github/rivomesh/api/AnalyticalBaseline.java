package io.github.rivomesh.api;

import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.Journal;
import io.github.rivomesh.cdc.TableSchema;

import java.util.List;

/** The journal evidence a native materializer needs to verify an externally prepared baseline. */
public final class AnalyticalBaseline {
    private AnalyticalBaseline() {}

    public record Cut(String tableId, String schemaSha256, String snapshotId, String positionSha256, long rows) {}

    /** Both bounded exports require an integer primary key and only integer or text payloads. */
    public static Cut boundedCut(TableSchema table, Journal.SnapshotState snapshot, int maximumRows,
                                 java.util.function.Function<String, IllegalStateException> failure, String invalidManifest) {
        for (var column : table.columns) {
            if (column.type != TableSchema.Type.INT64 && column.type != TableSchema.Type.STRING
                    || column.generationKind != null && !column.generationKind.isBlank()
                    || column.generationExpression != null && !column.generationExpression.isBlank())
                throw failure.apply("TABLE_UNSUPPORTED");
        }
        if (snapshot == null || !"COMPLETE".equals(snapshot.state) || !table.id.equals(snapshot.tableId)
                || snapshot.schemaVersion != table.version || snapshot.columnCount != table.columns.size()
                || snapshot.baseline == null || snapshot.snapshotId == null
                || !snapshot.snapshotId.matches("[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}")
                || snapshot.rows < 0 || snapshot.rows > maximumRows || snapshot.nextPart < 0 || snapshot.nextPart > snapshot.rows)
            throw failure.apply(invalidManifest);
        return new Cut(table.id, Codec.sha256(Codec.encode(table)), snapshot.snapshotId, Codec.sha256(Codec.encode(snapshot.baseline)), snapshot.rows);
    }

    public record PriorReceipt(String progress, long sequence, String identityHash, boolean hasSnapshotReceipt) {}

    @FunctionalInterface
    public interface RowEncoder {
        String encode(TableSchema table, List<Cell> row);
    }

    @FunctionalInterface
    public interface Health {
        void check() throws Exception;
    }
}
