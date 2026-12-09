package io.github.rivomesh.fixture.journal;

import io.github.rivomesh.PgCompatibleJdbcSession;
import io.github.rivomesh.PgCompatibleJournalDialect;
import io.github.rivomesh.api.JournalStoreProvider;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Properties;
import java.util.Set;

/** Test product compiled against the frozen core, without the PostgreSQL product JAR. */
public class ExternalJournalStore implements JournalStoreProvider {
    private static final String PRODUCT = "RIVOMESH_EXTERNAL_JOURNAL";
    private static final String PROFILE = "FIXTURE_RELATIONAL_JOURNAL_V1";
    private static final String PREFIX = "jdbc:fixture-journal://";

    @Override public Profile profile() {
        return new Profile(PRODUCT, PROFILE);
    }

    @Override public ConnectionProfile connectionProfile() {
        return new ConnectionProfile(Driver.class.getName(), PREFIX,
                "connectTimeout=3&loginTimeout=4&socketTimeout=4", 3, List.of("SELECT 1"));
    }

    @Override public TransactionDialect transactionDialect() {
        return PgCompatibleJournalDialect.INSTANCE;
    }

    @Override public Set<Feature> features() {
        return Set.of(Feature.QUALIFIED_PLACEMENT);
    }

    @Override public boolean supportsWriterAssignment() { return true; }

    @Override public boolean supportsWriterTarget(String targetProduct) {
        return "POSTGRESQL".equals(targetProduct);
    }

    @Override public boolean supportsWriterConnection(Connection connection) throws SQLException {
        return inspect(connection).writable();
    }

    @Override public String writerEpochMillisExpression() {
        return PgCompatibleJournalDialect.INSTANCE.epochMillisExpression();
    }

    @Override public Connection connectProbe(String url, String username, String password) throws SQLException {
        var credentials = new Properties();
        if (username != null) credentials.setProperty("user", username);
        if (password != null) credentials.setProperty("password", password);
        return new Driver().connect(connectionProfile().probeUrl(url), credentials);
    }

    @Override public Observation inspect(Connection connection) throws SQLException {
        try (var query = connection.createStatement()) {
            query.setQueryTimeout(5);
            try (var result = query.executeQuery("""
                    SELECT current_setting('server_version'), NOT pg_is_in_recovery(),
                           current_setting('application_name')
                    """)) {
                if (!result.next() || !"rivomesh-external-journal-fixture".equals(result.getString(3)))
                    throw new SQLException("FIXTURE_JOURNAL_DRIVER_REQUIRED");
                return new Observation(result.getString(1), result.getBoolean(2));
            }
        }
    }

    @Override public void requireCurrentLayout(Connection connection, String namespace) throws SQLException {
        PgCompatibleJournalDialect.INSTANCE.requireCurrentLayout(connection, namespace);
    }

    public static final class Driver extends org.postgresql.Driver {
        @Override public Connection connect(String url, Properties properties) throws SQLException {
            if (url == null || !url.startsWith(PREFIX)) return null;
            Properties session = new Properties();
            session.putAll(properties);
            session.setProperty("ApplicationName", "rivomesh-external-journal-fixture");
            Connection connection = super.connect("jdbc:postgresql://" + url.substring(PREFIX.length()), session);
            try {
                PgCompatibleJdbcSession.initialize(connection);
                return connection;
            } catch (SQLException failure) {
                try { connection.close(); }
                catch (SQLException closeFailure) { failure.addSuppressed(closeFailure); }
                throw failure;
            }
        }
    }

    public static final class Replacement extends ExternalJournalStore {}

    public static final class Incompatible extends ExternalJournalStore {
        @Override public Profile profile() {
            return new Profile(PRODUCT, "FIXTURE_RELATIONAL_JOURNAL_V2");
        }
    }
}
