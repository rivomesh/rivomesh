package io.github.rivomesh;

import io.github.rivomesh.api.JdbcSessionProvider;

import java.sql.Connection;
import java.util.Properties;

public final class Db2JdbcSession implements JdbcSessionProvider {
    // JCC's CONNECTION_CLOSE_WITH_ROLLBACK property value.
    private static final String CLOSE_WITH_ROLLBACK = "2";

    @Override public String driver() { return Db2ConnectionProfile.DRIVER; }

    @Override public void configure(Properties properties) {
        properties.putIfAbsent("loginTimeout", "5");
        properties.putIfAbsent("blockingReadConnectionTimeout", "12");
        properties.putIfAbsent("sslClientHostnameValidation", "BASIC");
        properties.setProperty("connectionCloseWithInFlightTransaction", CLOSE_WITH_ROLLBACK);
    }

    @Override public void initialize(Connection connection) {}
}
