package io.github.rivomesh;

import io.github.rivomesh.api.JournalStoreProvider;
import io.github.rivomesh.cdc.Gbase8cProfile;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;

public final class Gbase8cJournalProvider implements JournalStoreProvider {
    @Override public Profile profile() {
        return new Profile(Gbase8cSourceProvider.PRODUCT, "GBASE8C_PG_UTF8_RELATIONAL_JOURNAL_V1");
    }

    @Override public ConnectionProfile connectionProfile() {
        return new ConnectionProfile(Gbase8cSourceProvider.DRIVER, Gbase8cSourceProvider.PREFIX,
                "connectTimeout=5&loginTimeout=5&socketTimeout=5", 5,
                List.of("SELECT version()", "SHOW sql_compatibility", "SHOW server_encoding", "SHOW transaction_read_only"));
    }

    @Override public TransactionDialect transactionDialect() { return PgCompatibleJournalDialect.INSTANCE; }

    @Override public void validateEngine(Connection connection) throws SQLException {
        if (!"GBase8c".equalsIgnoreCase(connection.getMetaData().getDatabaseProductName()))
            throw new IllegalArgumentException("JOURNAL_PRODUCT_UNSUPPORTED");
    }

    @Override public Observation inspect(Connection connection) throws SQLException {
        var observed = Gbase8cProfile.observe(connection);
        try (var sql = connection.createStatement()) {
            sql.setQueryTimeout(5);
            try (var rows = sql.executeQuery("SHOW transaction_read_only")) {
                if (!rows.next()) throw new SQLException("GBASE8C_JOURNAL_PROFILE_UNAVAILABLE", "0A000");
                return new Observation(observed.get("version"), "off".equalsIgnoreCase(rows.getString(1)));
            }
        }
    }

    @Override public void requireCurrentLayout(Connection connection, String namespace) throws SQLException {
        PgCompatibleJournalDialect.INSTANCE.requireCurrentLayout(connection, namespace);
    }
}
