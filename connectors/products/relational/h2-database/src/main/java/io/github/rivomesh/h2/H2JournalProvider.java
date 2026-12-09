package io.github.rivomesh.h2;

import io.github.rivomesh.api.JournalStoreProvider;
import io.github.rivomesh.cdc.JournalObjectNames;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;

public final class H2JournalProvider implements JournalStoreProvider, JournalStoreProvider.TransactionDialect {
    @Override public Profile profile() { return new Profile(H2Connection.PRODUCT, "H2_MVSTORE_JOURNAL_V1"); }

    @Override public ConnectionProfile connectionProfile() {
        return new ConnectionProfile(H2Connection.DRIVER, H2Connection.PREFIX, null, 5, List.of("SELECT H2VERSION()"));
    }

    @Override public TransactionDialect transactionDialect() { return this; }
    @Override public void validateEndpoint(String endpoint) { H2Connection.validate(endpoint); }
    @Override public void validateEngine(Connection connection) throws SQLException { H2Connection.requireEngine(connection); }

    @Override public boolean provesSeparateSource(Connection connection, String sourceProduct) throws SQLException {
        return H2Connection.provesSeparateSource(connection, sourceProduct);
    }

    @Override public Observation inspect(Connection connection) throws SQLException {
        return new Observation(H2Connection.requireEngine(connection), !connection.getMetaData().isReadOnly());
    }

    @Override public String epochMillisQuery() {
        return "SELECT DATEDIFF('MILLISECOND', TIMESTAMP WITH TIME ZONE '1970-01-01 00:00:00+00:00', CURRENT_TIMESTAMP)";
    }

    @Override public String durableTableQuery() {
        return """
                SELECT TABLE_TYPE='BASE TABLE' AND STORAGE_TYPE='CACHED'
                FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?
                """;
    }

    @Override public String journalObjectsQuery() {
        return "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME IN (?,?)";
    }

    @Override public void requireCurrentLayout(Connection connection, String namespace) throws SQLException {
        try (var query = connection.prepareStatement(journalObjectsQuery())) {
            query.setQueryTimeout(5);
            query.setString(1, namespace);
            query.setString(2, JournalObjectNames.CURRENT_PREFIX + "job");
            query.setString(3, JournalObjectNames.LEGACY_PREFIX + "job");
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    if (rows.getString(1).equals(JournalObjectNames.LEGACY_PREFIX + "job"))
                        throw new IllegalStateException("JOURNAL_OBJECT_LAYOUT_MIGRATION_REQUIRED");
                }
            }
        }
    }

    @Override public void boundAcknowledgementIdle(Connection connection, long leaseMillis) throws SQLException {
        try (var statement = connection.createStatement()) {
            statement.execute("SET LOCK_TIMEOUT " + Math.max(1, Math.min(5000, leaseMillis / 2)));
        }
    }
}
