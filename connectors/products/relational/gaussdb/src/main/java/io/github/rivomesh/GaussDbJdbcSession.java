package io.github.rivomesh;

import io.github.rivomesh.api.JdbcSessionProvider;
import java.sql.Connection;
import java.sql.SQLException;

/** Session policy for the GaussDB JDBC driver, also used by openGauss. */
public final class GaussDbJdbcSession implements JdbcSessionProvider {
    @Override public String driver() { return GaussDbSnapshotSource.DRIVER; }

    @Override public void initialize(Connection connection) throws SQLException {
        PgCompatibleJdbcSession.initialize(connection);
    }
}
