package io.github.rivomesh;

import io.github.rivomesh.api.JournalStoreProvider;
import java.sql.Connection;
import java.sql.SQLException;

/** PostgreSQL storage used by the shared relational journal protocol. */
public final class PostgresqlJournalProvider implements JournalStoreProvider {
    @Override public Profile profile() { return new Profile("POSTGRESQL", "POSTGRESQL_RELATIONAL_JOURNAL_V1"); }

    @Override public Observation inspect(Connection connection) throws SQLException {
        try (var statement = connection.createStatement()) {
            statement.setQueryTimeout(5);
            try (var result = statement.executeQuery("""
                    SELECT pg_catalog.current_setting('server_version'),
                           NOT pg_catalog.pg_is_in_recovery()
                    """)) {
                if (!result.next()) throw new SQLException("POSTGRESQL_JOURNAL_PROFILE_UNAVAILABLE");
                return new Observation(result.getString(1), result.getBoolean(2));
            }
        }
    }

    @Override public void requireCurrentLayout(Connection connection, String namespace) throws SQLException {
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
