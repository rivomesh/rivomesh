package io.github.rivomesh;

import io.github.rivomesh.api.JournalStoreProvider;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Locale;

public final class KingbaseJournalProvider implements JournalStoreProvider {
    private static final String VERSION = "SELECT pg_catalog.version()";
    private static final String MODE = "SHOW database_mode";
    private static final String ENCODING = "SHOW server_encoding";
    private static final String READ_ONLY = "SHOW transaction_read_only";

    @Override public Profile profile() {
        return new Profile(KingbaseSourceProvider.PRODUCT, "KINGBASE_PG_UTF8_RELATIONAL_JOURNAL_V1");
    }

    @Override public ConnectionProfile connectionProfile() {
        return new ConnectionProfile(KingbaseSourceProvider.DRIVER, KingbaseSourceProvider.PREFIX,
                "connectTimeout=5&loginTimeout=5&socketTimeout=5", 5, List.of(VERSION, MODE, ENCODING, READ_ONLY));
    }

    @Override public TransactionDialect transactionDialect() { return PgCompatibleJournalDialect.INSTANCE; }

    @Override public void validateEngine(Connection connection) throws SQLException {
        if (!identifiesKingbase(connection.getMetaData().getDatabaseProductName()))
            throw new IllegalArgumentException("JOURNAL_PRODUCT_UNSUPPORTED");
    }

    @Override public Observation inspect(Connection connection) throws SQLException {
        validateEngine(connection);
        try (var statement = connection.createStatement()) {
            statement.setQueryTimeout(5);
            String version = scalar(statement, VERSION);
            if (!identifiesKingbase(version) || !"PG".equalsIgnoreCase(scalar(statement, MODE))
                    || !"UTF8".equalsIgnoreCase(scalar(statement, ENCODING)))
                throw new IllegalStateException("CONNECTION_PROFILE_MISMATCH");
            return new Observation(version, "off".equalsIgnoreCase(scalar(statement, READ_ONLY)));
        }
    }

    private static boolean identifiesKingbase(String value) {
        return value != null && value.toLowerCase(Locale.ROOT).contains("kingbase");
    }

    private static String scalar(java.sql.Statement statement, String query) throws SQLException {
        try (var rows = statement.executeQuery(query)) {
            if (!rows.next()) throw new SQLException("KINGBASE_JOURNAL_PROFILE_UNAVAILABLE", "0A000");
            return rows.getString(1);
        }
    }

    @Override public void requireCurrentLayout(Connection connection, String namespace) throws SQLException {
        PgCompatibleJournalDialect.INSTANCE.requireCurrentLayout(connection, namespace);
    }
}
