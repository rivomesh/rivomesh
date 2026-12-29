package io.github.rivomesh;

public final class PostgresRestrictedQueryProvider extends PgRestrictedQuery {
    public PostgresRestrictedQueryProvider() { super(17, "TRUE"); }
    @Override public String product() { return "POSTGRESQL"; }
}
