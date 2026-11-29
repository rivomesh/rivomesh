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
                GaussTargetProfile.requireWritable(database(OPEN), TargetProduct.OPENGAUSS));
        assertEquals("OPENGAUSS_TARGET_ENGINE_MISMATCH", failure(database(HUAWEI), TargetProduct.OPENGAUSS));
        assertEquals("OPENGAUSS_TARGET_ENGINE_MISMATCH", failure(database("PostgreSQL 17.12"), TargetProduct.OPENGAUSS));
        assertEquals("GAUSSDB_TARGET_ENGINE_MISMATCH", failure(database(OPEN), TargetProduct.GAUSSDB));
        assertEquals("GAUSSDB_TARGET_ENGINE_MISMATCH", failure(database("PostgreSQL 17.12"), TargetProduct.GAUSSDB));
        assertTrue(PostgresTargetObjectMigration.openGauss(database(OPEN)));
        assertFalse(PostgresTargetObjectMigration.openGauss(database(HUAWEI)));
    }

    @Test void distributedIdentityRequiresTheConnectedCoordinatorAndUnblocksOnlyReadOnlyProbes() throws SQLException {
        var coordinator = database(HUAWEI, 3L, 4L, 1L);
        assertEquals(Map.of("engine", "GAUSSDB", "version", HUAWEI, "topology", "DISTRIBUTED",
                "coordinators", "3", "dataNodes", "4"), GaussTargetProfile.check(coordinator, TargetProduct.GAUSSDB));
        var routing = routing(TargetProduct.GAUSSDB);
        assertEquals("GAUSSDB_TARGET_WRITE_UNQUALIFIED", assertThrows(IllegalStateException.class,
                () -> JdbcSink.checkReceiptLayout(coordinator, TargetProduct.GAUSSDB, "sync_meta", routing)).getMessage());
        assertEquals("GAUSSDB_DISTRIBUTED_COORDINATOR_REQUIRED",
                failure(database(HUAWEI, 0L, 0L, 0L), TargetProduct.GAUSSDB));
        assertEquals("GAUSSDB_DISTRIBUTED_COORDINATOR_REQUIRED",
                failure(database(HUAWEI, 3L, 4L, 0L), TargetProduct.GAUSSDB));
        assertEquals("GAUSSDB_DISTRIBUTED_COORDINATOR_REQUIRED",
                failure(database(HUAWEI, new SQLException("pgxc_node", "42P01")), TargetProduct.GAUSSDB));
        assertEquals("GAUSSDB_TARGET_TOPOLOGY_UNAVAILABLE",
                failure(database(HUAWEI, new SQLException("access", "42501")), TargetProduct.GAUSSDB));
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
        for (var product : List.of(TargetProduct.GAUSS, TargetProduct.OPENGAUSS)) {
            assertEquals("POSTGRES_TARGET_MIGRATION_REQUIRED", assertThrows(IllegalStateException.class,
                    () -> JdbcSink.checkReceiptLayout(existing, product, "sync_meta", routing(product))).getMessage());
        }
        // The legacy Huawei writer still uses the original layout rather than the openGauss migration path.
        JdbcSink.checkReceiptLayout(database(HUAWEI), TargetProduct.GAUSS, "sync_meta", routing(TargetProduct.GAUSS));
    }

    @Test void catalogExposesDifferentCapabilitiesForTheTwoProducts() {
        var gauss = AdapterCatalog.entries().stream().filter(row -> row.get("id").equals("GAUSSDB")).findFirst().orElseThrow();
        var open = AdapterCatalog.entries().stream().filter(row -> row.get("id").equals("OPENGAUSS")).findFirst().orElseThrow();
        assertEquals("PLANNED", gauss.get("status"));
        assertEquals("NATIVE_ENGINE_IDENTITY", gauss.get("connectionProbe"));
        assertEquals("UNAVAILABLE", gauss.get("rebuildMode"));
        assertFalse(gauss.containsKey("targetReceiptVersion"));
        assertFalse(gauss.containsKey("nativeProfiles"));
        assertEquals("PARTIALLY_VERIFIED", open.get("status"));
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
        return assertThrows(IllegalStateException.class, () -> GaussTargetProfile.check(connection, product)).getMessage();
    }

    private static Connection database(String version, Object... topology) {
        return proxy(Connection.class, (connection, operation, args) -> {
            if (!operation.getName().equals("createStatement")) throw new AssertionError(operation);
            return proxy(Statement.class, (statement, sqlOperation, sqlArgs) -> switch (sqlOperation.getName()) {
                case "close", "setQueryTimeout" -> null;
                case "executeQuery" -> {
                    String sql = (String) sqlArgs[0];
                    if (sql.equals("SELECT pg_catalog.version()")) yield row(version);
                    assertTrue(sql.contains("FROM pg_catalog.pgxc_node"));
                    assertTrue(sql.contains("pg_catalog.current_setting('pgxc_node_name')"));
                    if (topology.length == 1 && topology[0] instanceof SQLException error) throw error;
                    assertEquals(3, topology.length);
                    yield row(topology);
                }
                default -> throw new AssertionError(sqlOperation);
            });
        });
    }

    private static ResultSet row(Object... values) {
        return proxy(ResultSet.class, (result, operation, args) -> switch (operation.getName()) {
            case "next" -> true;
            case "getString", "getLong" -> values[(int) args[0] - 1];
            case "close" -> null;
            default -> throw new AssertionError(operation);
        });
    }

    private static <T> T proxy(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, handler));
    }
}
