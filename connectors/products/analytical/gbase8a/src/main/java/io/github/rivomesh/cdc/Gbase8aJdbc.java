package io.github.rivomesh.cdc;

import java.sql.Connection;
import java.sql.Driver;
import java.sql.SQLException;
import java.util.Map;
import java.util.Properties;

final class Gbase8aJdbc {
    private Gbase8aJdbc() {}

    static Connection open(String url, String username, String password) throws SQLException {
        return open(url, username, password, Map.of());
    }

    static Connection open(String url, String username, String password, Map<String, String> options) throws SQLException {
        Driver driver;
        try {
            driver = Class.forName(Gbase8aMaterializer.DRIVER).asSubclass(Driver.class).getDeclaredConstructor().newInstance();
        } catch (UnsupportedClassVersionError unsupported) {
            throw new SQLException("JDBC_DRIVER_JAVA_VERSION_UNSUPPORTED", "0A000", unsupported);
        } catch (LinkageError incompatible) {
            throw new SQLException("JDBC_DRIVER_LINKAGE_INVALID", "0A000", incompatible);
        } catch (ReflectiveOperationException unavailable) {
            throw new SQLException("JDBC_DRIVER_UNAVAILABLE", "0A000", unavailable);
        }
        var properties = new Properties();
        properties.putAll(options);
        if (username != null) properties.setProperty("user", username);
        if (password != null) properties.setProperty("password", password);
        var connection = driver.connect(url, properties);
        if (connection == null) throw new SQLException("DRIVER_URL_MISMATCH", "08001");
        return connection;
    }
}
