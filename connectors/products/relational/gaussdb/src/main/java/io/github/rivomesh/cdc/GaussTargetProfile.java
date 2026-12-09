package io.github.rivomesh.cdc;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;

/** Identifies native peers behind the shared Gauss JDBC transport. */
public final class GaussTargetProfile {
    public static final String COORDINATOR_REQUIRED = "GAUSSDB_DISTRIBUTED_COORDINATOR_REQUIRED";
    public static final String CENTRALIZED_SOURCE_UNQUALIFIED = "GAUSSDB_CENTRALIZED_SNAPSHOT_PROFILE_UNSUPPORTED";
    public static final String DISTRIBUTED_SOURCE_UNQUALIFIED = "GAUSSDB_SOURCE_TOPOLOGY_UNQUALIFIED";
    public static final String DISTRIBUTED_SNAPSHOT_KERNEL = "505.2.1.SPC0800";
    public static final String DISTRIBUTED_WRITE_UNQUALIFIED = "GAUSSDB_TARGET_WRITE_UNQUALIFIED";

    public static final String SERVER_VERSION_SQL = GaussServerIdentity.SERVER_VERSION_SQL;
    public static final String COORDINATOR_TOPOLOGY_SQL = """
            SELECT count(CASE WHEN node_type='C' THEN 1 END),
                   count(CASE WHEN node_type='D' THEN 1 END),
                   count(CASE WHEN node_type='C'
                              AND node_name::text=pg_catalog.current_setting('pgxc_node_name') THEN 1 END)
            FROM pg_catalog.pgxc_node
            """;

    public static final String DATA_NODE_TOPOLOGY_SQL = """
            SELECT node_name::text FROM pg_catalog.pgxc_node
            WHERE node_type='D' AND node_name::text=pg_catalog.current_setting('pgxc_node_name')
            """;

    public static final String CENTRALIZED_SNAPSHOT_SQL = """
            SELECT pg_catalog.current_setting('sql_compatibility'),
                   pg_catalog.current_setting('server_encoding'), pg_catalog.pg_is_in_recovery()
            """;

    public static final String CENTRALIZED_TOPOLOGY_SQL = """
            SELECT NOT EXISTS (SELECT 1 FROM pg_catalog.pgxc_node)
               AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_settings
                                WHERE name IN ('enable_stream_operator', 'enable_gtm_free'))
            """;

    private static final String UNSUPPORTED = "GAUSS_LEGACY_TARGET_ENGINE_UNSUPPORTED";
    private static final String TOPOLOGY = "GAUSS_LEGACY_TARGET_TOPOLOGY_UNCONFIRMED";

    private GaussTargetProfile() {}

    public static Map<String, String> check(Connection connection, String expected) throws SQLException {
        return inspect(connection, expected, true);
    }

    /** Confirms the engine independently of the topology required by a runnable synchronization profile. */
    public static Map<String, String> observe(Connection connection, String expected) throws SQLException {
        return inspect(connection, expected, false);
    }

    private static Map<String, String> inspect(Connection connection, String expected, boolean requireTopology)
            throws SQLException {
        if (!"GAUSSDB".equals(expected) && !"OPENGAUSS".equals(expected)) throw new IllegalArgumentException("GAUSS_PROFILE_REQUIRED");
        String version = GaussServerIdentity.serverVersion(connection);
        if ("OPENGAUSS".equals(expected)) return GaussServerIdentity.requireOpenGauss(version);
        if (!version.startsWith("gaussdb (GaussDB Kernel ") && !version.startsWith("(GaussDB Kernel "))
            throw new IllegalStateException("GAUSSDB_TARGET_ENGINE_MISMATCH");
        try (var query = connection.createStatement()) {
            query.setQueryTimeout(5);
            try (var rows = query.executeQuery(COORDINATOR_TOPOLOGY_SQL)) {
                if (!rows.next()) throw new SQLException("GAUSSDB_TARGET_TOPOLOGY_UNAVAILABLE");
                long coordinators = rows.getLong(1);
                long dataNodes = rows.getLong(2);
                if (coordinators == 0 && dataNodes == 0 && developerBuild(version)) {
                    requireDeveloperEngine(connection, version);
                    return Map.of("engine", expected, "version", version, "topology", "STANDALONE", "compatibility", "B");
                }
                if (coordinators < 1 || dataNodes < 1 || rows.getLong(3) != 1) {
                    if (requireTopology) throw new IllegalStateException(COORDINATOR_REQUIRED);
                    if (coordinators == 0 && dataNodes == 0 && observesCentralized(connection))
                        return Map.of("engine", expected, "version", version, "topology", "CENTRALIZED",
                                "coordinators", "0", "dataNodes", "0");
                    String dataNode = dataNodes > 0 ? connectedDataNode(connection) : null;
                    if (dataNode != null)
                        return Map.of("engine", expected, "version", version, "topology", "DISTRIBUTED_DN",
                                "coordinators", Long.toString(coordinators), "dataNodes", Long.toString(dataNodes),
                                "dataNode", dataNode);
                    return Map.of("engine", expected, "version", version, "topology", "UNCONFIRMED",
                            "topologyEvidence", COORDINATOR_REQUIRED,
                            "coordinators", Long.toString(coordinators), "dataNodes", Long.toString(dataNodes));
                }
                return Map.of("engine", expected, "version", version, "topology", "DISTRIBUTED",
                        "coordinators", Long.toString(coordinators), "dataNodes", Long.toString(dataNodes));
            }
        } catch (SQLException error) {
            String evidence = switch (error.getSQLState() == null ? "" : error.getSQLState()) {
                case "42P01", "42704" -> COORDINATOR_REQUIRED;
                case "42501" -> "GAUSSDB_TARGET_TOPOLOGY_UNAVAILABLE";
                default -> null;
            };
            if (evidence == null) throw error;
            if (requireTopology) throw new IllegalStateException(evidence, error);
            return Map.of("engine", expected, "version", version, "topology", "UNCONFIRMED",
                    "topologyEvidence", evidence);
        }
    }

    public static String connectedDataNode(Connection connection) throws SQLException {
        try (var query = connection.createStatement()) {
            query.setQueryTimeout(5);
            try (var rows = query.executeQuery(DATA_NODE_TOPOLOGY_SQL)) {
                if (!rows.next()) return null;
                String name = rows.getString(1);
                return rows.next() ? null : name;
            }
        }
    }

    private static boolean observesCentralized(Connection connection) throws SQLException {
        // Huawei documents an empty pgxc_node catalog for centralized deployments.
        // Also check for user-visible distributed GUCs to avoid inferring a type from counts alone.
        try (var query = connection.createStatement()) {
            query.setQueryTimeout(5);
            try (var rows = query.executeQuery(CENTRALIZED_TOPOLOGY_SQL)) {
                return rows.next() && rows.getBoolean(1);
            }
        }
    }

    public static boolean coordinatorDecodingDisabled(String options) {
        return java.util.regex.Pattern.compile("(?i)\\benable-cn-decode\\s*=\\s*(?:off|false|0)\\b")
                .matcher(options).find();
    }

    public static boolean supportsCaptureEncoding(boolean distributed, String encoding) {
        return "UTF8".equals(encoding) || distributed && "SQL_ASCII".equals(encoding);
    }

    public static boolean supportsDistributedSnapshot(Map<String, String> profile) {
        return "DISTRIBUTED".equals(profile.get("topology")) && matchesCommercialSnapshotKernel(profile);
    }

    public static boolean supportsCentralizedSnapshot(Map<String, String> profile, String compatibility,
                                                     String encoding, Boolean inRecovery) {
        return "CENTRALIZED".equals(profile.get("topology")) && matchesCommercialSnapshotKernel(profile)
                && "B".equals(compatibility) && "UTF8".equals(encoding) && Boolean.FALSE.equals(inRecovery);
    }

    private static boolean matchesCommercialSnapshotKernel(Map<String, String> profile) {
        String version = profile.get("version");
        return version != null && (version.startsWith("gaussdb (GaussDB Kernel " + DISTRIBUTED_SNAPSHOT_KERNEL + " ")
                    || version.startsWith("(GaussDB Kernel " + DISTRIBUTED_SNAPSHOT_KERNEL + " "));
    }

    public static boolean blocksSnapshotStart(String code) {
        return COORDINATOR_REQUIRED.equals(code) || CENTRALIZED_SOURCE_UNQUALIFIED.equals(code)
                || DISTRIBUTED_SOURCE_UNQUALIFIED.equals(code);
    }

    public static Map<String, String> requireDistributed(Connection connection) throws SQLException {
        var identity = check(connection, "GAUSSDB");
        if (!"DISTRIBUTED".equals(identity.get("topology")))
            throw new IllegalStateException(COORDINATOR_REQUIRED);
        return identity;
    }

    public static Map<String, String> requireWritable(Connection connection, String expected) throws SQLException {
        var identity = check(connection, expected);
        if ("DISTRIBUTED".equals(identity.get("topology"))) throw new IllegalStateException(DISTRIBUTED_WRITE_UNQUALIFIED);
        return identity;
    }

    static boolean developerBuild(String version) {
        return version.startsWith("gaussdb (GaussDB Kernel 507.0.T1 build abb74b87)");
    }

    static void requireDeveloperEngine(Connection db, String version) throws SQLException {
        if (!developerBuild(version)) throw new IllegalStateException(UNSUPPORTED);
        try (var statement = db.createStatement()) {
            statement.setQueryTimeout(5);
            try (var rows = statement.executeQuery("SELECT datcompatibility FROM pg_catalog.pg_database WHERE datname=pg_catalog.current_database()")) {
                if (!rows.next() || !"B".equals(rows.getString(1))) throw new IllegalStateException(UNSUPPORTED);
            }
            if (!hasDistributedCatalog(db)) throw new IllegalStateException(TOPOLOGY);
            try (var rows = statement.executeQuery("SELECT 1 FROM pg_catalog.pgxc_node LIMIT 1")) {
                if (rows.next()) throw new IllegalStateException(DISTRIBUTED_WRITE_UNQUALIFIED);
            }
            // The distributed node catalog alone does not identify a standalone node.
            try (var rows = statement.executeQuery("""
                    SELECT local_role,static_connections,db_state,pg_catalog.pg_is_in_recovery()
                    FROM pg_catalog.pg_stat_get_stream_replications()
                    """)) {
                if (!rows.next() || !"Normal".equals(rows.getString(1)) || rows.getInt(2) != 0 || rows.wasNull()
                        || !"Normal".equals(rows.getString(3)) || rows.getBoolean(4) || rows.wasNull() || rows.next())
                    throw new IllegalStateException(TOPOLOGY);
            }
        } catch (SQLException unavailable) {
            String state = unavailable.getSQLState();
            if (state != null && (state.startsWith("42") || "0A000".equals(state)))
                throw new IllegalStateException(TOPOLOGY, unavailable);
            throw unavailable;
        }
    }

    static boolean hasDistributedCatalog(Connection db) throws SQLException {
        try (var statement = db.createStatement()) {
            statement.setQueryTimeout(5);
            try (var rows = statement.executeQuery("""
                    SELECT 1 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                    WHERE n.nspname='pg_catalog' AND c.relname='pgxc_node'
                    """)) {
                return rows.next();
            }
        }
    }
}
