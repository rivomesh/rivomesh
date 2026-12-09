package io.github.rivomesh.sqlserver;

import io.github.rivomesh.api.JdbcSessionProvider;

import java.sql.*;
import java.util.Properties;

public final class SqlServerJdbcSession implements JdbcSessionProvider {
    @Override public String driver() { return SqlServerTargetDialect.DRIVER; }
    @Override public void initialize(Connection connection) {}

    @Override public void configure(Properties properties) {
        properties.putIfAbsent("loginTimeout", "5");
        properties.putIfAbsent("socketTimeout", "30000");
    }

    @Override public SQLException connectionFailure(SQLException failure) {
        return switch (failure.getErrorCode()) {
            case 4060, 927, 942, 945 -> retry(failure);
            default -> failure;
        };
    }

    @Override public boolean maskedDatabaseLogin(SQLException failure) { return failure.getErrorCode() == 18456; }

    @Override public SQLException loginFailure(Driver driver, String endpoint, Properties properties, SQLException failure) {
        return maskedDatabaseLogin(failure) && databaseAvailableForRetry(driver, endpoint, properties)
                ? retry(failure) : failure;
    }

    @Override public boolean retryDatabaseLogin(Driver driver, String endpoint, Properties properties) {
        properties.setProperty("loginTimeout", "5");
        properties.setProperty("socketTimeout", "5000");
        return databaseAvailableForRetry(driver, endpoint, properties);
    }

    private static SQLException retry(SQLException failure) {
        return new SQLTransientConnectionException("SQLSERVER_DATABASE_CONNECTION_RETRY", "08006", failure);
    }

    private static boolean databaseAvailableForRetry(Driver instance,String url,Properties credentials) {
        // The login error can hide the underlying state. Confirm an outage or a recovered
        // database using the same login on master before converting it to a retryable error.
        try {
            for (DriverPropertyInfo property : instance.getPropertyInfo(url, credentials)) {
                if (!"databaseName".equalsIgnoreCase(property.name) || property.value == null
                        || property.value.isBlank() || "master".equalsIgnoreCase(property.value)) continue;
                Properties probe = new Properties();
                probe.putAll(credentials);
                probe.setProperty("databaseName", "master");
                try (Connection c = instance.connect(url, probe); PreparedStatement check = c.prepareStatement("""
                        SELECT CONVERT(varchar(24),DATABASEPROPERTYEX(?,'Status')),HAS_DBACCESS(?)
                        WHERE DB_NAME()='master'
                        """)) {
                    check.setQueryTimeout(5);
                    check.setNString(1, property.value);
                    check.setNString(2, property.value);
                    try (ResultSet result = check.executeQuery()) {
                        if (!result.next()) return false;
                        String state = result.getString(1);
                        return "OFFLINE".equals(state) || "RESTORING".equals(state) || "RECOVERING".equals(state)
                                || "RECOVERY_PENDING".equals(state) || "ONLINE".equals(state) && result.getInt(2) == 1;
                    }
                }
            }
        } catch (SQLException unavailable) {
            // Preserve the original authentication error when the diagnostic connection cannot authenticate.
        }
        return false;
    }

}
