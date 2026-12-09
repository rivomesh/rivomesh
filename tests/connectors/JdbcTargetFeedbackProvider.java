package io.github.rivomesh.fixture.jdbc;

import io.github.rivomesh.api.JdbcTargetProvider;
import io.github.rivomesh.api.TaskScope;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

/** Exposes PostgreSQL through an independent driver class and address scheme. */
public final class JdbcTargetFeedbackProvider implements JdbcTargetProvider {
    public static final String PRODUCT = "RIVOMESH_FEEDBACK_FIXTURE";
    private static final String PREFIX = "jdbc:feedback-fixture://";

    @Override public Profile profile() {
        return new Profile(PRODUCT, "JDBC destination identity fixture", "FEEDBACK_PG_V1",
                Engine.POSTGRESQL, null, List.of());
    }

    @Override public TaskProfile taskProfile() {
        return new TaskProfile(Set.of("POSTGRESQL", "RIVOMESH_FEEDBACK_SOURCE"), Set.of(TaskScope.Mode.SNAPSHOT_AND_INCREMENTAL));
    }

    @Override public String jdbcDriver() { return FixtureDriver.class.getName(); }

    @Override public void validateEndpoint(String endpoint) {
        if (endpoint == null || !endpoint.startsWith(PREFIX)
                || org.postgresql.Driver.parseURL(FixtureDriver.nativeUrl(endpoint), null) == null)
            throw new IllegalArgumentException("JDBC_TARGET_ENDPOINT_INVALID");
    }

    @Override public void validateOptions(Map<String, String> options) {
        if (!options.isEmpty()) throw new IllegalArgumentException("JDBC_TARGET_OPTION_INVALID");
    }

    @Override public String destinationKey(String endpoint) { return endpoint; }

    @Override public Database inspect(Connection connection) throws SQLException {
        return new Database(connection.getCatalog(), connection.getMetaData().getDatabaseProductVersion(),
                connection.getCatalog());
    }

    @Override public List<String> schemas(Connection connection, String after, int limit) { return List.of(); }

    @Override public void checkReceiptLayout(Connection connection, String schema) {}

    @Override public String columnType(TableSchema.Column column, String engineType, Map<String, String> options) {
        return engineType;
    }

    public static final class FixtureDriver extends org.postgresql.Driver {
        private static final String RETARGET = "?fixtureRetarget=true";
        private static final AtomicBoolean SEEN = new AtomicBoolean();

        static String nativeUrl(String url) {
            String converted = "jdbc:postgresql://" + url.substring(PREFIX.length());
            return converted.endsWith(RETARGET) ? converted.substring(0, converted.length() - RETARGET.length())
                    : converted;
        }

        @Override public Connection connect(String url, Properties info) throws SQLException {
            if (!url.startsWith(PREFIX)) return null;
            String chosen = nativeUrl(url);
            if (url.endsWith(RETARGET) && SEEN.getAndSet(true))
                chosen = chosen.substring(0, chosen.lastIndexOf('/') + 1) + "postgres";
            return super.connect(chosen, info);
        }
    }
}
