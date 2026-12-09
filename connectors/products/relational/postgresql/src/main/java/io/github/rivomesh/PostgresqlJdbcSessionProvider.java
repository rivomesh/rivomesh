package io.github.rivomesh;

import io.github.rivomesh.api.JdbcSessionProvider;
import java.sql.Connection;
import java.sql.SQLException;

/** PostgreSQL JDBC session policy for host-opened connections. */
public final class PostgresqlJdbcSessionProvider implements JdbcSessionProvider {
    @Override public String driver() { return "org.postgresql.Driver"; }

    @Override public void initialize(Connection connection) throws SQLException {
        PgCompatibleJdbcSession.initialize(connection);
    }
}
