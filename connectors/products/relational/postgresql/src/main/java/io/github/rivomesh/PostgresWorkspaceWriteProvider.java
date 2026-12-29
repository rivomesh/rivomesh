package io.github.rivomesh;

public final class PostgresWorkspaceWriteProvider extends PgWorkspaceWriter {
    public PostgresWorkspaceWriteProvider() { super(new PostgresRestrictedQueryProvider(), null, null); }
    PostgresWorkspaceWriteProvider(TransactionConnection transactions) {
        super(new PostgresRestrictedQueryProvider(), null, java.util.Objects.requireNonNull(transactions));
    }
    @Override public String product() { return "POSTGRESQL"; }
}
