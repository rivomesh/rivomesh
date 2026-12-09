package io.github.rivomesh.cdc;

/** Doris V1 storage and baseline options. */
public final class DorisOptions {
    private DorisOptions() {}

    public enum Indexes { INVERTED, NONE }

    public record ParquetBaseline(String file, long backendId) {
        public ParquetBaseline {
            if (file == null || !file.matches("[A-Za-z0-9_]{1,64}\\.parquet") || backendId < 1)
                throw new IllegalStateException("DORIS_PARQUET_BASELINE_FILE_SCOPE_INVALID");
        }
    }
}
