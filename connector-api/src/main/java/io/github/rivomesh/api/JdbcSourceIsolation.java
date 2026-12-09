package io.github.rivomesh.api;

import java.sql.Connection;
import java.sql.SQLException;

/** Optional physical separation proof for an opened JDBC destination or journal. */
public interface JdbcSourceIsolation {
    /** True only when this connection is on a native engine that cannot be the specified source. */
    default boolean provesSeparateSource(Connection connection, String sourceProduct) throws SQLException {
        return false;
    }
}
