package io.github.rivomesh.cdc;

/** Clickhouse V1 storage and baseline options. */
public final class ClickHouseOptions {
    private ClickHouseOptions() {}

    public enum Indexes { DATA_SKIPPING, NONE }

    public record BackupBaseline(String database, String table) {
        public BackupBaseline {
            if (database == null || table == null || !database.matches("[A-Za-z0-9_]{1,128}")
                    || !table.matches("[A-Za-z0-9_]{1,128}"))
                throw new IllegalStateException("CLICKHOUSE_BACKUP_BASELINE_IDENTIFIER_INVALID");
        }
    }
}
