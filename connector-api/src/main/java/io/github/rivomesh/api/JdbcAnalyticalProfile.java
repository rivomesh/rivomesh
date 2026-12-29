package io.github.rivomesh.api;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;

/** The product-specific checks behind the shared JDBC snapshot, writer and journal engines. */
public interface JdbcAnalyticalProfile {
    String product();

    String verify(Connection connection) throws SQLException;

    default String databaseListSql() { return null; }

    interface Coordinator extends JdbcAnalyticalProfile {
        boolean matchesDatabaseProduct(String lowercaseName);
        String ownershipRowSecuritySql();
        String snapshotRelationFilter();
        String journalDdl(String sql);
        String requireWritableCoordinator(Connection connection) throws SQLException;
        void configureWriter(Connection connection) throws SQLException;
    }

    interface PostgresMpp extends Coordinator, ReplicationProfile.KeyedTarget {
        @Override default boolean matchesDatabaseProduct(String lowercaseName) {
            return lowercaseName.contains("postgresql");
        }


        String versionSignature();
        String qualifiedWriterVersion();
        String heapWriterSetting();
        String ordinaryRelationFilter();
        /** Some older coordinators do not expose a row-security column. */
        default String ownershipRowSecuritySql() {
            return "COALESCE((row_to_json(c)->>'relrowsecurity')::boolean,false)";
        }

        default String snapshotRelationFilter() {
            return "NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhrelid = c.oid OR i.inhparent = c.oid)"
                    + " AND " + ordinaryRelationFilter();
        }

        default String journalDdl(String sql) { return sql; }

        @Override default String databaseListSql() {
            return """
                    SELECT datname FROM pg_catalog.pg_database
                    WHERE datallowconn AND (NOT datistemplate OR datname=pg_catalog.current_database())
                      AND pg_catalog.has_database_privilege(oid,'CONNECT')
                    ORDER BY datname
                    """;
        }

        @Override default String verify(Connection connection) throws SQLException {
            try (var statement = connection.createStatement()) {
                statement.setQueryTimeout(5);
                try (var rows = statement.executeQuery("SELECT pg_catalog.version()")) {
                    if (!rows.next()) throw new IllegalStateException("CONNECTION_PROFILE_MISMATCH");
                    String version = rows.getString(1);
                    if (version == null || !matchesVersion(version.toLowerCase(Locale.ROOT)))
                        throw new IllegalStateException("CONNECTION_PROFILE_MISMATCH");
                    var release = Pattern.compile("(?i)" + Pattern.quote(versionSignature()) + "(?: database)?[ /]+([0-9]+(?:\\.[0-9]+)+)")
                            .matcher(version);
                    return release.find() ? release.group(1) : null;
                }
            }
        }

        default boolean matchesVersion(String lowerCaseVersion) {
            return lowerCaseVersion.contains(versionSignature());
        }

        default String requireWritableCoordinator(Connection connection) throws SQLException {
            String version = verify(connection);
            if (!qualifiedWriterVersion().equals(version))
                throw new IllegalStateException("MPP_WRITER_VERSION_UNSUPPORTED");
            try (var query = connection.createStatement()) {
                query.setQueryTimeout(5);
                try (var row = query.executeQuery("""
                        SELECT current_setting('gp_role'), current_setting('server_encoding'),
                               current_setting('transaction_read_only')
                        """)) {
                    if (!row.next() || !"dispatch".equals(row.getString(1)) || !"UTF8".equals(row.getString(2))
                            || !"off".equals(row.getString(3)))
                        throw new IllegalStateException("MPP_WRITABLE_UTF8_COORDINATOR_REQUIRED");
                }
            }
            return version;
        }

        default void configureWriter(Connection connection) throws SQLException {
            requireWritableCoordinator(connection);
            try (var query = connection.createStatement()) {
                query.setQueryTimeout(5);
                for (String sql : List.of("SET synchronous_commit=on",
                        "SET gp_create_table_random_default_distribution=off", heapWriterSetting(), "SET lock_timeout='5s'"))
                    query.execute(sql);
            }
        }
    }
}
