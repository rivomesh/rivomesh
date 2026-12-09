package io.github.rivomesh;

import io.github.rivomesh.api.JournalStoreProvider;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;

/** Native journal operations shared by PostgreSQL and its compatible JDBC storage engines. */
public enum PgCompatibleJournalDialect implements JournalStoreProvider.TransactionDialect {
    INSTANCE;

    public boolean compatibleProduct(String product) {
        return product.contains("postgres") || product.contains("gauss");
    }

    @Override public SQLException acknowledgementFailure(SQLException failure) {
        return "25P03".equals(failure.getSQLState())
                ? new SQLTransientConnectionException("JOURNAL_ACK_CONNECTION_EXPIRED", "08006", failure)
                : failure;
    }

    public String epochMillisExpression() {
        return "CAST(EXTRACT(EPOCH FROM clock_timestamp())*1000 AS BIGINT)";
    }

    @Override public String epochMillisQuery() {
        return "SELECT " + epochMillisExpression();
    }

    @Override public String durableTableQuery() {
        return """
                SELECT r.relkind='r' AND r.relpersistence='p' AND NOT r.relhasrules
                FROM pg_catalog.pg_class r JOIN pg_catalog.pg_namespace n ON r.relnamespace=n.oid
                WHERE n.nspname=? AND r.relname=?
                """;
    }

    @Override public String journalObjectsQuery() {
        return """
                SELECT c.relname FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname=? AND c.relname IN (?,?) AND c.relkind IN ('r','p')
                """;
    }

    public boolean namespaceExists(Connection connection, String namespace) throws SQLException {
        try (var query = connection.prepareStatement("SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname=?")) {
            query.setString(1, namespace);
            try (var rows = query.executeQuery()) {
                return rows.next();
            }
        }
    }

    @Override
    public void boundAcknowledgementIdle(Connection connection, long leaseMillis) throws SQLException {
        // Install the bound before taking journal row locks in case the client disappears.
        try (var query = connection.prepareStatement("""
                SELECT pg_catalog.set_config('idle_in_transaction_session_timeout',
                    least(coalesce(nullif(setting::bigint,0),2147483647),?)::text || 'ms', true)
                FROM pg_catalog.pg_settings WHERE name='idle_in_transaction_session_timeout'
                """)) {
            query.setLong(1, Math.min(leaseMillis, Integer.MAX_VALUE));
            try (var applied = query.executeQuery()) {
                if (!applied.next()) throw new IllegalStateException("JOURNAL_ACK_IDLE_TIMEOUT_UNAVAILABLE");
            }
        }
    }

    /** The PostgreSQL-family journal layout is shared by PostgreSQL and compatible engines. */
    public void requireCurrentLayout(Connection connection, String namespace) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT c.relname FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname=? AND c.relname IN (?,?)
                """)) {
            query.setQueryTimeout(5);
            query.setString(1, namespace);
            query.setString(2, "rm3_job");
            query.setString(3, "rm_job");
            boolean legacy = false, current = false;
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    if (("rm3_job").equals(rows.getString(1))) legacy = true;
                    else current = true;
                }
            }
            if (legacy) throw new IllegalStateException(current ? "POSTGRES_JOURNAL_MIGRATION_NAME_COLLISION"
                    : "JOURNAL_OBJECT_NAMES_MIGRATION_REQUIRED");
        }
    }
}
