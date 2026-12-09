package io.github.rivomesh;

import io.github.rivomesh.api.JdbcSessionProvider;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;

public final class SqlIJdbcSession implements JdbcSessionProvider {
    @Override public String driver() { return "com.gbasedbt.jdbc.Driver"; }
    @Override public void initialize(Connection connection) {}

    @Override public SQLException connectionFailure(SQLException failure) {
        // SQLI refuses login during the quiescent phase of a server restart.
        return failure.getErrorCode() == -27002
                ? new SQLTransientConnectionException("GBASE8S_QUIESCENT_RETRY", "08006", failure) : failure;
    }
}
