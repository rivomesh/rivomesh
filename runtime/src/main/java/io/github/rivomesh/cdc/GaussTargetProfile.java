package io.github.rivomesh.cdc;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;

/** Identifies native peers behind the shared Gauss JDBC transport. */
public final class GaussTargetProfile {
    public static final String DISTRIBUTED_WRITE_UNQUALIFIED = "GAUSSDB_TARGET_WRITE_UNQUALIFIED";

    private GaussTargetProfile() {}

    public static Map<String, String> check(Connection connection, TargetProduct expected) throws SQLException {
        if (expected == null || !expected.explicitGaussProduct()) throw new IllegalArgumentException("GAUSS_PROFILE_REQUIRED");
        String version = serverVersion(connection);
        if (expected == TargetProduct.OPENGAUSS) {
            if (!isOpenGauss(version)) throw new IllegalStateException("OPENGAUSS_TARGET_ENGINE_MISMATCH");
            return Map.of("engine", expected.name(), "version", version);
        }
        if (!version.startsWith("gaussdb (GaussDB Kernel ") && !version.startsWith("(GaussDB Kernel "))
            throw new IllegalStateException("GAUSSDB_TARGET_ENGINE_MISMATCH");
        try (var query = connection.createStatement()) {
            query.setQueryTimeout(5);
            try (var rows = query.executeQuery("""
                    SELECT count(CASE WHEN node_type='C' THEN 1 END),
                           count(CASE WHEN node_type='D' THEN 1 END),
                           count(CASE WHEN node_type='C'
                                      AND node_name::text=pg_catalog.current_setting('pgxc_node_name') THEN 1 END)
                    FROM pg_catalog.pgxc_node
                    """)) {
                if (!rows.next()) throw new SQLException("GAUSSDB_TARGET_TOPOLOGY_UNAVAILABLE");
                long coordinators = rows.getLong(1);
                long dataNodes = rows.getLong(2);
                if (coordinators < 1 || dataNodes < 1 || rows.getLong(3) != 1)
                    throw new IllegalStateException("GAUSSDB_DISTRIBUTED_COORDINATOR_REQUIRED");
                return Map.of("engine", expected.name(), "version", version, "topology", "DISTRIBUTED",
                        "coordinators", Long.toString(coordinators), "dataNodes", Long.toString(dataNodes));
            }
        } catch (SQLException error) {
            if ("42P01".equals(error.getSQLState()) || "42704".equals(error.getSQLState()))
                throw new IllegalStateException("GAUSSDB_DISTRIBUTED_COORDINATOR_REQUIRED", error);
            if ("42501".equals(error.getSQLState()))
                throw new IllegalStateException("GAUSSDB_TARGET_TOPOLOGY_UNAVAILABLE", error);
            throw error;
        }
    }

    public static Map<String, String> requireWritable(Connection connection, TargetProduct expected) throws SQLException {
        var identity = check(connection, expected);
        if (expected == TargetProduct.GAUSSDB) throw new IllegalStateException(DISTRIBUTED_WRITE_UNQUALIFIED);
        return identity;
    }

    static String serverVersion(Connection connection) throws SQLException {
        try (var query = connection.createStatement()) {
            query.setQueryTimeout(5);
            try (var rows = query.executeQuery("SELECT pg_catalog.version()")) {
                if (!rows.next()) throw new SQLException("TARGET_VERSION_UNAVAILABLE");
                String version = rows.getString(1);
                if (version == null) throw new SQLException("TARGET_VERSION_UNAVAILABLE");
                return version;
            }
        }
    }

    static boolean isOpenGauss(String version) {
        return version.startsWith("(openGauss ") || version.startsWith("openGauss ");
    }
}
