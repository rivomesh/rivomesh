package io.github.rivomesh;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class JdbcConnectionsTimeoutTest {
    private static Connection driver(Throwable failure) {
        return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class}, (proxy, method, args) -> {
                    assertEquals("setNetworkTimeout", method.getName());
                    assertEquals(5000, args[1]);
                    if (failure != null) throw failure;
                    return null;
                });
    }

    @Test void toleratesMissingOptionalJdbcMethod() throws Exception {
        JdbcConnections.tryNetworkTimeout(driver(null), 5000);
        JdbcConnections.tryNetworkTimeout(driver(new AbstractMethodError()), 5000);
        JdbcConnections.tryNetworkTimeout(driver(new SQLFeatureNotSupportedException()), 5000);
    }

    @Test void retainsRealDriverFailure() {
        var error = new SQLException("connection closed", "08003");
        assertSame(error, assertThrows(SQLException.class,
                () -> JdbcConnections.tryNetworkTimeout(driver(error), 5000)));
    }
}
