package io.github.rivomesh.cdc;

import io.github.rivomesh.platform.AdapterCatalog;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class GaussTargetProfileTest {
    private static final String OPEN = "(openGauss 7.0.0-RC3 build f08516a2) compiled at 2026-03-26";
    private static final String HUAWEI = "gaussdb (GaussDB Kernel 507.0.T1 build abb74b87) compiled at 2026-09-14";

    @Test void nativeVersionDistinguishesOpenGaussFromHuaweiAndPostgres() throws SQLException {
        assertEquals(Map.of("engine", "OPENGAUSS", "version", OPEN),
                GaussTargetProfile.requireWritable(database(OPEN), "OPENGAUSS"));
        assertEquals("OPENGAUSS_TARGET_ENGINE_MISMATCH", failure(database(HUAWEI), TargetProduct.fromName("OPENGAUSS")));
        assertEquals("OPENGAUSS_TARGET_ENGINE_MISMATCH", failure(database("PostgreSQL 17.12"), TargetProduct.fromName("OPENGAUSS")));
        assertEquals("GAUSSDB_TARGET_ENGINE_MISMATCH", failure(database(OPEN), TargetProduct.fromName("GAUSSDB")));
        assertEquals("GAUSSDB_TARGET_ENGINE_MISMATCH", failure(database("PostgreSQL 17.12"), TargetProduct.fromName("GAUSSDB")));
        assertTrue(GaussServerIdentity.connectedToOpenGauss(database(OPEN)));
        assertFalse(GaussServerIdentity.connectedToOpenGauss(database(HUAWEI)));
    }

    @Test void distributedIdentityRequiresTheConnectedCoordinatorAndUnblocksOnlyReadOnlyProbes() throws SQLException {
        String distributed = "gaussdb (GaussDB Kernel distributed-test)";

        var coordinator = database(distributed, 3L, 4L, 1L);
        assertEquals(Map.of("engine", "GAUSSDB", "version", distributed, "topology", "DISTRIBUTED",
                "coordinators", "3", "dataNodes", "4"), GaussTargetProfile.check(coordinator, "GAUSSDB"));
        var routing = routing(TargetProduct.fromName("GAUSSDB"));
        assertEquals("GAUSSDB_TARGET_WRITE_UNQUALIFIED", assertThrows(IllegalStateException.class,
                () -> JdbcSink.checkReceiptLayout(coordinator, TargetProduct.fromName("GAUSSDB"), "sync_meta", routing)).getMessage());
        assertEquals("GAUSSDB_DISTRIBUTED_COORDINATOR_REQUIRED",
                failure(database(distributed, 0L, 0L, 0L), TargetProduct.fromName("GAUSSDB")));
        assertEquals("GAUSSDB_DISTRIBUTED_COORDINATOR_REQUIRED",
                failure(database(distributed, 3L, 4L, 0L), TargetProduct.fromName("GAUSSDB")));
        assertEquals("GAUSSDB_DISTRIBUTED_COORDINATOR_REQUIRED",
                failure(database(distributed, new SQLException("pgxc_node", "42P01")), TargetProduct.fromName("GAUSSDB")));
        assertEquals("GAUSSDB_TARGET_TOPOLOGY_UNAVAILABLE",
                failure(database(distributed, new SQLException("access", "42501")), TargetProduct.fromName("GAUSSDB")));
    }

    @Test void centralizedCatalogAdmitsOnlyQualifiedSnapshots() throws SQLException {
        String version = "gaussdb (GaussDB Kernel 505.2.1.SPC0800 build test)";
        var centralized = database(version, 0L, 0L, 0L, true);
        var observed = GaussTargetProfile.observe(centralized, "GAUSSDB");
        assertEquals("CENTRALIZED", observed.get("topology"));
        assertEquals("0", observed.get("coordinators"));
        assertEquals("0", observed.get("dataNodes"));
        assertFalse(GaussTargetProfile.supportsDistributedSnapshot(observed));
        assertTrue(GaussTargetProfile.supportsCentralizedSnapshot(observed, "B", "UTF8", false));
        assertFalse(GaussTargetProfile.supportsCentralizedSnapshot(observed, "B", "UTF8", true));
        assertFalse(GaussTargetProfile.supportsCentralizedSnapshot(observed, "A", "UTF8", false));
        assertThrows(IllegalStateException.class,
                () -> GaussTargetProfile.requireWritable(centralized, "GAUSSDB"));
        assertEquals("UNCONFIRMED", GaussTargetProfile.observe(
                database(version, 0L, 0L, 0L, false), "GAUSSDB").get("topology"));
        assertEquals("UNCONFIRMED", GaussTargetProfile.observe(
                database(version, 3L, 3L, 0L), "GAUSSDB").get("topology"));
        var dn = database(version, 3L, 3L, 0L, "dn_6001");
        var observedDn = GaussTargetProfile.observe(dn, "GAUSSDB");
        assertEquals("DISTRIBUTED_DN", observedDn.get("topology"));
        assertEquals("dn_6001", observedDn.get("dataNode"));
        assertFalse(GaussTargetProfile.supportsDistributedSnapshot(observedDn));
        assertEquals(GaussTargetProfile.COORDINATOR_REQUIRED, failure(dn, TargetProduct.fromName("GAUSSDB")));
    }

    @Test void nativeOpenGaussUsesTheSameReceiptGuardUnderBothIdentifiers() throws SQLException {
        var existing = proxy(Connection.class, (connection, operation, args) -> switch (operation.getName()) {
            case "createStatement" -> database(OPEN).createStatement();
            case "prepareStatement" -> {
                assertTrue(((String) args[0]).contains("FROM pg_catalog.pg_class"));
                yield proxy(PreparedStatement.class, (query, action, parameters) -> switch (action.getName()) {
                    case "close", "setQueryTimeout", "setString", "setInt" -> null;
                    case "executeQuery" -> row("rm3_sink_job");
                    default -> throw new AssertionError(action);
                });
            }
            default -> throw new AssertionError(operation);
        });
        for (var product : List.of(TargetProduct.fromName("GAUSS"), TargetProduct.fromName("OPENGAUSS"))) {
            assertEquals("POSTGRES_TARGET_MIGRATION_REQUIRED", assertThrows(IllegalStateException.class,
                    () -> JdbcSink.checkReceiptLayout(existing, product, "sync_meta", routing(product))).getMessage());
        }
        // The legacy Huawei writer still uses the original layout rather than the openGauss migration path.
        JdbcSink.checkReceiptLayout(database(HUAWEI), TargetProduct.fromName("GAUSS"), "sync_meta", routing(TargetProduct.fromName("GAUSS")));
    }

    @Test void aTransportFailureDuringTheDeveloperIdentityCheckRemainsRetryable() {
        var broken = new SQLException("Connection lost", "08006");
        var connection = proxy(Connection.class, (db, operation, args) -> {
            assertEquals("createStatement", operation.getName());
            return proxy(Statement.class, (query, action, parameters) -> switch (action.getName()) {
                case "setQueryTimeout", "close" -> null;
                case "executeQuery" -> {
                    if ("SELECT pg_catalog.version()".equals(parameters[0])) yield row(HUAWEI);
                    throw broken;
                }
                default -> throw new AssertionError(action);
            });
        });
        assertEquals(broken, assertThrows(SQLException.class,
                () -> GaussTargetProfile.requireWritable(connection, "GAUSSDB")));
    }

    @Test void catalogExposesDifferentCapabilitiesForGaussProducts() {
        var gauss = AdapterCatalog.entries().stream().filter(row -> row.get("id").equals("GAUSSDB")).findFirst().orElseThrow();
        var open = AdapterCatalog.entries().stream().filter(row -> row.get("id").equals("OPENGAUSS")).findFirst().orElseThrow();
        assertEquals("AVAILABLE", gauss.get("status"));
        assertTrue(gauss.get("nativeProfiles").contains("507.0.T1 / DEVELOPER_STANDALONE_B"));
        assertEquals("AVAILABLE", open.get("status"));
        assertEquals(TargetProduct.fromName("GAUSSDB"), TargetProduct.fromName("GAUSSDB_DEVELOPER"));
        assertFalse(AdapterCatalog.entries().stream().anyMatch(row -> row.get("id").equals("GAUSSDB_DEVELOPER")));
        assertFalse(AdapterCatalog.entries().stream().anyMatch(row -> row.get("id").equals("GAUSS_POSTGRESQL")));
    }

    @Test void catalogDistinguishesNativeProfilesAndProtocolVersionsByRole() {
        var postgresRoles = AdapterCatalog.entries().stream().filter(row -> row.get("id").equals("POSTGRESQL")).toList();
        var source = postgresRoles.stream().filter(row -> row.get("role").equals("SOURCE")).findFirst().orElseThrow();
        var sink = postgresRoles.stream().filter(row -> row.get("role").equals("SINK")).findFirst().orElseThrow();
        assertEquals("1", source.get("connectorSpiVersion"));
        assertEquals("1", source.get("sourcePositionVersion"));
        assertFalse(source.containsKey("targetReceiptVersion"));
        assertTrue(source.get("nativeProfiles").contains("18.7 / SYNCHRONIZED_SLOT_PROMOTION / SNAPSHOT,INCREMENTAL"));
        assertEquals("1", sink.get("targetReceiptVersion"));
        assertFalse(sink.get("nativeProfiles").contains("18.7"));
    }

    private static TableRouting routing(TargetProduct product) {
        return new TableRouting(Map.of("source", "replica"), List.of(), false, product, "sync_meta");
    }

    private static String failure(Connection connection, TargetProduct product) {
        return assertThrows(IllegalStateException.class, () -> GaussTargetProfile.check(connection, product.wireId())).getMessage();
    }

    private static Connection database(String version, Object... topology) {
        return proxy(Connection.class, (connection, operation, args) -> {
            if (!operation.getName().equals("createStatement")) throw new AssertionError(operation);
            return proxy(Statement.class, (statement, sqlOperation, sqlArgs) -> switch (sqlOperation.getName()) {
                case "close", "setQueryTimeout" -> null;
                case "executeQuery" -> {
                    String sql = (String) sqlArgs[0];
                    if (sql.equals("SELECT pg_catalog.version()")) yield row(version);
                    if (sql.equals(GaussTargetProfile.CENTRALIZED_TOPOLOGY_SQL)) yield row(topology[3]);
                    if (sql.equals(GaussTargetProfile.DATA_NODE_TOPOLOGY_SQL)) {
                        if (topology.length == 4 && topology[3] instanceof String name) {
                            var available = new java.util.concurrent.atomic.AtomicBoolean(true);
                            yield proxy(ResultSet.class, (result, action, parameters) -> switch (action.getName()) {
                                case "next" -> available.getAndSet(false);
                                case "getString" -> name;
                                case "close" -> null;
                                default -> throw new AssertionError(action);
                            });
                        }
                        yield proxy(ResultSet.class, (result, action, parameters) -> switch (action.getName()) {
                            case "next" -> false;
                            case "close" -> null;
                            default -> throw new AssertionError(action);
                        });
                    }
                    assertTrue(sql.contains("FROM pg_catalog.pgxc_node"));
                    assertTrue(sql.contains("pg_catalog.current_setting('pgxc_node_name')"));
                    if (topology.length == 1 && topology[0] instanceof SQLException error) throw error;
                    assertTrue(topology.length == 3 || topology.length == 4);
                    yield row(topology[0], topology[1], topology[2]);
                }
                default -> throw new AssertionError(sqlOperation);
            });
        });
    }

    private static ResultSet row(Object... values) {
        return proxy(ResultSet.class, (result, operation, args) -> switch (operation.getName()) {
            case "next" -> true;
            case "getString", "getLong", "getBoolean" -> values[(int) args[0] - 1];
            case "close" -> null;
            default -> throw new AssertionError(operation);
        });
    }

    private static <T> T proxy(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, handler));
    }
}
