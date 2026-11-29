package io.github.rivomesh.platform;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

import static io.github.rivomesh.platform.ConnectionRoleChecks.Role.DESTINATION;
import static io.github.rivomesh.platform.ConnectionRoleChecks.Role.SOURCE;
import static io.github.rivomesh.platform.ConnectionRoleChecks.Status.FAILED;
import static io.github.rivomesh.platform.ConnectionRoleChecks.Status.NOT_CHECKED;
import static io.github.rivomesh.platform.ConnectionRoleChecks.Status.UNKNOWN;
import static io.github.rivomesh.platform.ConnectionRoleChecks.Status.VERIFIED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class ConnectionRoleChecksTest {
    @Test void mysqlWithoutDefaultDatabaseStillChecksBinloggingAndGtidIndependently() {
        var database = new Database(
                row("DATABASE()", (Object) null),
                row("@@global.log_bin", true, "ROW", "FULL", "OFF", "ON"));
        var result = ConnectionRoleChecks.inspect("MYSQL", SOURCE, database.connect(), null, null, null);
        database.complete();
        assertStatus(VERIFIED, result, "LOGIN", "MYSQL_BINARY_LOG", "MYSQL_ROW_FORMAT", "MYSQL_FULL_ROW_IMAGE");
        assertStatus(NOT_CHECKED, result, "CONNECTION_DATABASE", "SOURCE_READ");
        assertStatus(FAILED, result, "MYSQL_GTID", "SOURCE_CDC");
    }

    @Test void mismatchedDatabaseSkipsCatalogAccessInTheWrongScope() {
        var database = new Database(row("current_database()", "private-actual-database"));
        var result = ConnectionRoleChecks.inspect("POSTGRESQL", DESTINATION, database.connect(),
                "private-wrong-database", "business", "metadata");
        database.complete();
        assertStatus(FAILED, result, "CONNECTION_DATABASE");
        assertStatus(NOT_CHECKED, result, "DESTINATION_CATALOG", "DESTINATION_BUSINESS_SCHEMA",
                "DESTINATION_MANAGED_SCHEMA", "DESTINATION_DDL", "DESTINATION_WRITE", "DESTINATION_RECEIPT");
        assertFalse(result.toString().contains("private-"));
    }

    @Test void destinationSchemaSelectionIsBoundAndUnknownMetadataDoesNotBecomeWritePermission() {
        String business = "business's records";
        var database = new Database(
                row("current_database()", "target"),
                row("FROM pg_catalog.pg_namespace LIMIT 1", true),
                new Step("pg_catalog.has_schema_privilege", List.of(business), new Object[] {true}, null),
                new Step("pg_catalog.has_schema_privilege", List.of("metadata"), null, null));
        var result = ConnectionRoleChecks.inspect("POSTGRESQL", DESTINATION, database.connect(), "target", business, "metadata");
        database.complete();
        assertStatus(VERIFIED, result, "CONNECTION_DATABASE", "DESTINATION_CATALOG", "DESTINATION_BUSINESS_SCHEMA");
        assertStatus(UNKNOWN, result, "DESTINATION_MANAGED_SCHEMA");
        assertStatus(NOT_CHECKED, result, "DESTINATION_DDL", "DESTINATION_WRITE", "DESTINATION_RECEIPT");
        assertFalse(result.toString().contains(business));
    }

    @Test void oracleReportsArchiveAndLogminerMetadataWithoutStartingMining() {
        var database = new Database(
                row("SYS_CONTEXT", "CDB$ROOT"),
                row("SYS.V_$DATABASE", "ARCHIVELOG", "PRIMARY", "READ WRITE", "YES", "IMPLICIT"),
                row("SYS.SESSION_PRIVS", true),
                new Step("SYS.ALL_PROCEDURES", List.of(), null,
                        new SQLException("hidden endpoint, bad password", "42000", 1031)),
                new Step("SYS.V_$ARCHIVED_LOG", List.of(), null, new SQLTimeoutException("hidden archive path")));
        var result = ConnectionRoleChecks.inspect("ORACLE", SOURCE, database.connect(), "CDB$ROOT", null, null);
        database.complete();
        assertStatus(VERIFIED, result, "ORACLE_CDB_ROOT", "ORACLE_ARCHIVELOG_PRIMARY",
                "ORACLE_FORCE_SUPPLEMENTAL_LOGGING", "ORACLE_LOGMINER_PRIVILEGE");
        assertStatus(UNKNOWN, result, "ORACLE_LOGMINER_METADATA", "ORACLE_ARCHIVE_METADATA");
        assertStatus(NOT_CHECKED, result, "SOURCE_CDC");
        assertEquals("METADATA_ACCESS_DENIED", find(result, "ORACLE_LOGMINER_METADATA").evidence());
        assertEquals("METADATA_DEADLINE_EXCEEDED", find(result, "ORACLE_ARCHIVE_METADATA").evidence());
        assertFalse(result.toString().contains("hidden"));
    }

    @Test void sqlServerDatabaseCdcDoesNotProveSnapshotIsolationOrCapture() {
        var database = new Database(row("DB_NAME()", "sales"), row("FROM sys.databases", true, 3, false));
        var result = ConnectionRoleChecks.inspect("SQLSERVER", SOURCE, database.connect(), "sales", null, null);
        database.complete();
        assertStatus(VERIFIED, result, "SQLSERVER_DATABASE_CDC", "SQLSERVER_WRITABLE_DATABASE");
        assertStatus(FAILED, result, "SQLSERVER_SNAPSHOT_ISOLATION", "SOURCE_CDC");
        assertStatus(NOT_CHECKED, result, "SOURCE_READ");
    }

    @Test void unsupportedOrMalformedRequestsNeverIssueSql() {
        var database = new Database();
        assertFalse(ConnectionRoleChecks.supports("GAUSS_POSTGRESQL"));
        assertFalse(ConnectionRoleChecks.supports("OCEANBASE"));
        assertThrows(IllegalArgumentException.class,
                () -> ConnectionRoleChecks.inspect("OCEANBASE", SOURCE, database.connect(), null, null, null));
        assertThrows(IllegalArgumentException.class,
                () -> ConnectionRoleChecks.inspect("POSTGRESQL", DESTINATION, database.connect(), null, "bad\nname", null));
        database.complete();
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "RIVOMESH_CW07_NATIVE_PORT", matches = "[0-9]+")
    void readsNativePostgresWalRoleDatabaseAndSchemaUsageSeparately() throws SQLException {
        try (var capture = nativeConnection("cw07_capture"); var viewer = nativeConnection("cw07_viewer")) {
            var captureChecks = ConnectionRoleChecks.inspect("POSTGRESQL", SOURCE, capture, "cw07_db", null, null);
            assertStatus(VERIFIED, captureChecks, "LOGIN", "CONNECTION_DATABASE", "POSTGRESQL_LOGICAL_WAL",
                    "POSTGRESQL_PRIMARY", "POSTGRESQL_REPLICATION_ROLE", "POSTGRESQL_SOURCE_VERSION", "POSTGRESQL_UTF8");
            assertStatus(NOT_CHECKED, captureChecks, "SOURCE_READ", "SOURCE_CDC");

            var viewerSource = ConnectionRoleChecks.inspect("POSTGRESQL", SOURCE, viewer, "cw07_db", null, null);
            assertStatus(FAILED, viewerSource, "POSTGRESQL_REPLICATION_ROLE", "SOURCE_CDC");

            var target = ConnectionRoleChecks.inspect("POSTGRESQL", DESTINATION, viewer, "cw07_db", "business", "managed");
            assertStatus(VERIFIED, target, "DESTINATION_CATALOG", "DESTINATION_BUSINESS_SCHEMA");
            assertStatus(FAILED, target, "DESTINATION_MANAGED_SCHEMA");
            assertStatus(NOT_CHECKED, target, "DESTINATION_DDL", "DESTINATION_WRITE", "DESTINATION_RECEIPT");

            var missing = ConnectionRoleChecks.inspect("POSTGRESQL", DESTINATION, viewer, "cw07_db", null, "not_created");
            assertStatus(NOT_CHECKED, missing, "DESTINATION_BUSINESS_SCHEMA");
            assertStatus(UNKNOWN, missing, "DESTINATION_MANAGED_SCHEMA");
            assertFalse(viewer.isClosed());
        }
    }

    private static Connection nativeConnection(String user) throws SQLException {
        String port = System.getenv("RIVOMESH_CW07_NATIVE_PORT");
        var properties = new Properties();
        properties.setProperty("user", user);
        properties.setProperty("password", "cw07-local-fixture");
        properties.setProperty("socketTimeout", "3");
        return new org.postgresql.Driver().connect("jdbc:postgresql://127.0.0.1:" + port + "/cw07_db", properties);
    }

    private static void assertStatus(ConnectionRoleChecks.Status expected, List<ConnectionRoleChecks.Check> checks,
                                     String... ids) {
        for (String id : ids) assertEquals(expected, find(checks, id).status(), id);
    }

    private static ConnectionRoleChecks.Check find(List<ConnectionRoleChecks.Check> checks, String id) {
        return checks.stream().filter(check -> id.equals(check.id())).findFirst().orElseThrow();
    }

    private static Step row(String sqlContains, Object... values) {
        return new Step(sqlContains, List.of(), values, null);
    }

    private record Step(String sqlContains, List<String> parameters, Object[] values, SQLException failure) {}

    private static final class Database {
        private final ArrayDeque<Step> steps;

        Database(Step... steps) { this.steps = new ArrayDeque<>(List.of(steps)); }

        Connection connect() {
            return (Connection) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] {Connection.class},
                    (proxy, method, arguments) -> switch (method.getName()) {
                        case "isClosed" -> false;
                        case "prepareStatement" -> prepared((String) arguments[0]);
                        default -> throw new AssertionError("Unexpected connection method " + method.getName());
                    });
        }

        private PreparedStatement prepared(String sql) {
            Step step = steps.remove();
            assertTrue(sql.startsWith("SELECT "), sql);
            assertTrue(sql.contains(step.sqlContains()), sql);
            assertFalse(sql.contains(";"), sql);
            step.parameters().forEach(parameter -> assertFalse(sql.contains(parameter), sql));
            var parameters = new ArrayList<>();
            var timeoutSet = new AtomicBoolean();
            var limitSet = new AtomicBoolean();
            return (PreparedStatement) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] {PreparedStatement.class},
                    (proxy, method, arguments) -> switch (method.getName()) {
                        case "close" -> null;
                        case "setQueryTimeout" -> {
                            int seconds = (int) arguments[0];
                            assertTrue(seconds >= 1 && seconds <= 2);
                            timeoutSet.set(true);
                            yield null;
                        }
                        case "setMaxRows" -> {
                            assertEquals(1, arguments[0]);
                            limitSet.set(true);
                            yield null;
                        }
                        case "setString" -> {
                            assertEquals(parameters.size() + 1, arguments[0]);
                            parameters.add(arguments[1]);
                            yield null;
                        }
                        case "executeQuery" -> {
                            assertEquals(step.parameters(), parameters);
                            assertTrue(timeoutSet.get());
                            assertTrue(limitSet.get());
                            if (step.failure() != null) throw step.failure();
                            yield result(step.values());
                        }
                        default -> throw new AssertionError("Unexpected statement method " + method.getName());
                    });
        }

        private ResultSet result(Object[] values) {
            var read = new AtomicBoolean();
            var wasNull = new AtomicBoolean();
            return (ResultSet) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] {ResultSet.class},
                    (proxy, method, arguments) -> {
                        String operation = method.getName();
                        if (operation.equals("close")) return null;
                        if (operation.equals("next")) return !read.getAndSet(true) && values != null;
                        if (operation.equals("wasNull")) return wasNull.get();
                        Object value = values[(int) arguments[0] - 1];
                        wasNull.set(value == null);
                        return switch (operation) {
                            case "getString" -> (String) value;
                            case "getBoolean" -> value != null && (Boolean) value;
                            case "getInt" -> value == null ? 0 : (Integer) value;
                            default -> throw new AssertionError("Unexpected result method " + operation);
                        };
                    });
        }

        void complete() { assertTrue(steps.isEmpty()); }
    }
}
