package io.github.rivomesh.platform;

import io.github.rivomesh.PgCompatibleJdbcSession;
import io.github.rivomesh.api.JdbcSessionProvider;
import java.sql.Connection;
import java.sql.SQLException;

/** Fallback session policy for an externally supplied shared-control driver. */
public final class ControlStoreJdbcSession implements JdbcSessionProvider {
    @Override public String driver() { return ControlStoreJdbcDialect.JDBC_DRIVER; }

    @Override public boolean fallback() { return true; }

    @Override public void initialize(Connection connection) throws SQLException {
        PgCompatibleJdbcSession.initialize(connection);
    }
}
