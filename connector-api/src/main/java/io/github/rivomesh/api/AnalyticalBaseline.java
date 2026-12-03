package io.github.rivomesh.api;

import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.TableSchema;

import java.util.List;

/** The journal evidence a native materializer needs to verify an externally prepared baseline. */
public final class AnalyticalBaseline {
    private AnalyticalBaseline() {}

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
