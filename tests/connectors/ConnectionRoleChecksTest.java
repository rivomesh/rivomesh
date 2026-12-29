package io.github.rivomesh.platform;

import io.github.rivomesh.api.JdbcSourceRoleReview.Check;
import io.github.rivomesh.api.JdbcSourceRoleReview.Status;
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
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

import static io.github.rivomesh.platform.ConnectionRoleChecks.Role.DESTINATION;
import static io.github.rivomesh.platform.ConnectionRoleChecks.Role.SOURCE;
import static io.github.rivomesh.api.JdbcSourceRoleReview.Status.FAILED;
import static io.github.rivomesh.api.JdbcSourceRoleReview.Status.NOT_CHECKED;
import static io.github.rivomesh.api.JdbcSourceRoleReview.Status.UNKNOWN;
import static io.github.rivomesh.api.JdbcSourceRoleReview.Status.VERIFIED;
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

    @Test void polarDbSourceChecksBinlogWithoutOpeningTheChangeStream() {
        var database = new Database(row("DATABASE()", "business"),
                row("@@global.log_bin", true, "ROW", "FULL", "ON", "ON"));
        var result = ConnectionRoleChecks.inspect("POLARDB", SOURCE, database.connect(), "business", null, null);
        database.complete();
        assertStatus(VERIFIED, result, "LOGIN", "CONNECTION_DATABASE");
        assertStatus(NOT_CHECKED, result, "SOURCE_READ", "SOURCE_CDC");
        assertStatus(VERIFIED, result, "MYSQL_BINARY_LOG", "MYSQL_ROW_FORMAT", "MYSQL_FULL_ROW_IMAGE", "MYSQL_GTID");
        assertEquals("CHANGE_STREAM_NOT_ATTEMPTED", find(result, "SOURCE_CDC").evidence());
    }

    @Test void polarDbTargetChecksThePrimaryWithoutAttemptingWrites() {
        var database = new Database(row("DATABASE()", "business"),
                row("@@GLOBAL.read_only", false), row("SCHEMATA LIMIT 1", true));
        var result = ConnectionRoleChecks.inspect("POLARDB", DESTINATION, database.connect(), "business", null, null);
        database.complete();
        assertStatus(VERIFIED, result, "LOGIN", "CONNECTION_DATABASE", "POLARDB_PRIMARY", "DESTINATION_CATALOG");
        assertStatus(NOT_CHECKED, result, "DESTINATION_DDL", "DESTINATION_WRITE", "DESTINATION_RECEIPT");
    }

    @Test void polarDbJournalChecksTheSelectedDatabaseAndRejectsReadOnlyNodes() {
        var database = new Database(row("@@GLOBAL.read_only", true),
                new Step("information_schema.SCHEMATA", List.of("rm_log"), new Object[] {true}, null));
        var result = ConnectionRoleChecks.inspectJournal("POLARDB", database.connect(), "rm_log", "8.0.2");
        database.complete();
        assertStatus(VERIFIED, result, "LOGIN", "CONNECTION_PRODUCT_PROFILE", "POLARDB_JOURNAL_DATABASE");
        assertStatus(FAILED, result, "POLARDB_PRIMARY");
        assertStatus(NOT_CHECKED, result, "POLARDB_JOURNAL_WRITE");
        assertEquals("POLARDB_PRIMARY_ENDPOINT_REQUIRED", find(result, "POLARDB_PRIMARY").evidence());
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

    @Test void oceanBaseJournalUsesTheMySqlTenantToCheckVisibilityWithoutWrites() {
        var database = new Database(new Step("information_schema.SCHEMATA", List.of("rm_log"), new Object[] {true}, null));
        var result = ConnectionRoleChecks.inspectJournal("OCEANBASE", database.connect(), "rm_log", "4.3.5.6");
        database.complete();
        assertStatus(VERIFIED, result, "LOGIN", "CONNECTION_PRODUCT_PROFILE", "OCEANBASE_JOURNAL_DATABASE");
        assertStatus(NOT_CHECKED, result, "OCEANBASE_JOURNAL_WRITE");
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

    @Test void openGaussReportsConfigurationFailuresSeparatelyFromPrimaryStatus() {
        var database = new Database(row("current_database()", "business"),
                row("pg_catalog.pg_is_in_recovery()", "A", "UTF8", "logical", "off", false));
        var result = ConnectionRoleChecks.inspect("OPENGAUSS", SOURCE, database.connect(), "business", null, null);
        database.complete();
        assertStatus(VERIFIED, result, "OPENGAUSS_PRIMARY", "OPENGAUSS_UTF8", "OPENGAUSS_LOGICAL_WAL");
        assertStatus(FAILED, result, "OPENGAUSS_PG_COMPATIBILITY", "OPENGAUSS_SUBSCRIPTION", "SOURCE_CDC");
        assertEquals("SELECT_OPENGAUSS_PG_DATABASE", find(result, "OPENGAUSS_PG_COMPATIBILITY").remedy());
        assertEquals("ENABLE_OPENGAUSS_SUBSCRIPTION", find(result, "OPENGAUSS_SUBSCRIPTION").remedy());
    }

    @Test void openGaussMetadataPermissionFailureStaysUnconfirmed() {
        var database = new Database(row("current_database()", "business"),
                new Step("pg_catalog.pg_is_in_recovery()", List.of(), null, new SQLException("private", "42501")));
        var result = ConnectionRoleChecks.inspect("OPENGAUSS", SOURCE, database.connect(), "business", null, null);
        database.complete();
        assertStatus(UNKNOWN, result, "OPENGAUSS_PRIMARY", "OPENGAUSS_UTF8", "OPENGAUSS_LOGICAL_WAL",
                "OPENGAUSS_PG_COMPATIBILITY", "OPENGAUSS_SUBSCRIPTION");
        assertEquals("METADATA_ACCESS_DENIED", find(result, "OPENGAUSS_LOGICAL_WAL").evidence());
        assertStatus(NOT_CHECKED, result, "SOURCE_CDC");
    }

    @Test void distributedGaussDbReportsObservedCoordinatorEvidenceWithoutDecoding() {
        var database = new Database(row("current_database()", "business"),
                row("max_wal_senders", "logical", "20", "20"),
                row("rolreplication", false),
                row("FROM pg_catalog.pg_replication_slots", "0"));
        var result = connectionChecksOnDistributedGauss(database);
        database.complete();
        assertStatus(VERIFIED, result, "LOGIN", "CONNECTION_DATABASE", "GAUSSDB_COORDINATOR",
                "GAUSSDB_COORDINATOR_WAL", "GAUSSDB_COORDINATOR_SLOTS");
        assertStatus(NOT_CHECKED, result, "SOURCE_READ", "SOURCE_CDC");
        assertStatus(FAILED, result, "GAUSSDB_CAPTURE_ROLE");
        assertStatus(VERIFIED, result, "GAUSSDB_SOURCE_MODE");
        assertEquals("GAUSSDB_DISTRIBUTED_SNAPSHOT_SUPPORTED", find(result, "GAUSSDB_SOURCE_MODE").evidence());
        assertEquals("GAUSSDB_DISTRIBUTED_CAPTURE_NOT_ATTEMPTED", find(result, "SOURCE_CDC").evidence());
        assertEquals(Map.of("kernel", "505.2.1.SPC0800", "coordinators", "3", "dataNodes", "3"),
                find(result, "GAUSSDB_COORDINATOR").details());
        assertEquals(Map.of("walLevel", "logical", "slots", "20", "senders", "20"),
                find(result, "GAUSSDB_COORDINATOR_WAL").details());
        assertEquals(Map.of("canCreateSlot", "false"), find(result, "GAUSSDB_CAPTURE_ROLE").details());
        assertEquals(List.of(GaussDbSlotProvision.REPLICATION_PRIVILEGE_SQL),
                find(result, "GAUSSDB_CAPTURE_ROLE").verificationSql());
        assertEquals("SELECT pg_catalog.version()", find(result, "GAUSSDB_COORDINATOR").verificationSql().getFirst());
        assertEquals(List.of(), find(result, "GAUSSDB_SOURCE_MODE").verificationSql());
        assertEquals(Map.of("logicalSlots", "0"), find(result, "GAUSSDB_COORDINATOR_SLOTS").details());
    }

    @Test void directGaussDataNodeReportsLocalReadOnlyConditions() {
        var database = new Database(row("current_database()", "business"),
                row("max_wal_senders", "logical", "20", "20"),
                row("rolreplication", true),
                row("FROM pg_catalog.pg_replication_slots", "1"));
        var result = ConnectionRoleChecks.inspect("GAUSSDB", SOURCE, database.connect(), "business",
                null, null, Map.of("topology", "DISTRIBUTED_DN", "dataNode", "dn_6001"));
        database.complete();
        assertStatus(VERIFIED, result, "GAUSSDB_DATA_NODE", "GAUSSDB_DN_WAL", "GAUSSDB_DN_SLOTS");
        assertEquals(Map.of("dataNode", "dn_6001"), find(result, "GAUSSDB_DATA_NODE").details());
        assertStatus(NOT_CHECKED, result, "SOURCE_CDC");
        assertEquals("GAUSSDB_DN_CAPTURE_NOT_ATTEMPTED", find(result, "SOURCE_CDC").evidence());
    }

    @Test void visibleGaussDbReplicationPrivilegeAndWalDoNotQualifyCaptureOrProveSlotAccess() {
        var database = new Database(row("current_database()", "business"),
                row("max_wal_senders", "logical", "20", "20"),
                row("rolreplication", true),
                new Step("FROM pg_catalog.pg_replication_slots", List.of(), null,
                        new SQLException("private diagnostic", "42501")));
        var result = ConnectionRoleChecks.inspect("GAUSSDB", SOURCE, database.connect(), "business", null, null,
                Map.of("topology", "DISTRIBUTED", "coordinators", "3", "dataNodes", "3",
                        "version", "gaussdb (GaussDB Kernel 505.2.2.SPC0800 build other)"));
        database.complete();
        assertStatus(VERIFIED, result, "GAUSSDB_CAPTURE_ROLE", "GAUSSDB_COORDINATOR_WAL");
        assertStatus(FAILED, result, "GAUSSDB_SOURCE_MODE");
        assertStatus(UNKNOWN, result, "GAUSSDB_COORDINATOR_SLOTS");
        assertStatus(NOT_CHECKED, result, "SOURCE_CDC");
        assertEquals("METADATA_ACCESS_DENIED", find(result, "GAUSSDB_COORDINATOR_SLOTS").evidence());
        assertEquals(Map.of(), find(result, "GAUSSDB_COORDINATOR_SLOTS").details());
        assertTrue(find(result, "GAUSSDB_COORDINATOR_SLOTS").verificationSql().getFirst().startsWith("SELECT count(*)"));
        assertFalse(result.toString().contains("private"));
    }

    private static List<Check> connectionChecksOnDistributedGauss(Database database) {
        return ConnectionRoleChecks.inspect("GAUSSDB", SOURCE, database.connect(), "business",
                null, null, Map.of("topology", "DISTRIBUTED", "coordinators", "3", "dataNodes", "3",
                        "version", "gaussdb (GaussDB Kernel 505.2.1.SPC0800 build native)"));
    }

    @Test void centralizedGaussReportsLoginEngineAndTopologyIndependentlyOfSynchronization() {
        var database = new Database(row("current_database()", "business"),
                row("server_encoding", "B", "UTF8", false),
                row("max_wal_senders", "logical", "20", "20"),
                row("rolreplication", false),
                row("FROM pg_catalog.pg_replication_slots", "0"));
        var result = ConnectionRoleChecks.inspect("GAUSSDB", SOURCE, database.connect(), "business",
                null, null, Map.of("topology", "CENTRALIZED", "coordinators", "0", "dataNodes", "0",
                        "version", "gaussdb (GaussDB Kernel 505.2.1.SPC0800 build native)"));
        database.complete();
        assertStatus(VERIFIED, result, "LOGIN", "CONNECTION_PRODUCT_PROFILE", "CONNECTION_DATABASE",
                "GAUSSDB_TOPOLOGY", "GAUSSDB_CENTRALIZED_WAL", "GAUSSDB_CENTRALIZED_SLOTS");
        assertStatus(VERIFIED, result, "GAUSSDB_SOURCE_MODE");
        assertStatus(NOT_CHECKED, result, "SOURCE_CDC");
        assertEquals("GAUSSDB_CENTRALIZED_SNAPSHOT_SUPPORTED", find(result, "GAUSSDB_SOURCE_MODE").evidence());
        assertEquals("GAUSSDB_CENTRALIZED_OBSERVED", find(result, "GAUSSDB_TOPOLOGY").evidence());
        assertEquals("GAUSSDB_REPLICATION_ATTRIBUTE_MISSING", find(result, "GAUSSDB_CAPTURE_ROLE").evidence());
        assertEquals("GAUSSDB_CENTRALIZED_CAPTURE_NOT_ATTEMPTED", find(result, "SOURCE_CDC").evidence());
    }

    @Test void anEngineMismatchIsReportedOnlyAfterTheLoginStep() {
        var result = ConnectionRoleChecks.profileMismatch(new Database().connect(), "GAUSSDB");
        assertStatus(VERIFIED, result, "LOGIN");
        assertStatus(FAILED, result, "CONNECTION_PRODUCT_PROFILE");
        assertEquals("CONNECTION_PROFILE_MISMATCH", find(result, "CONNECTION_PRODUCT_PROFILE").evidence());
    }

    @Test void standaloneGaussDbStillReportsSnapshotScope() {
        var database = new Database(row("current_database()", "business"));
        var result = ConnectionRoleChecks.inspect("GAUSSDB", SOURCE, database.connect(), "business",
                null, null, Map.of("topology", "STANDALONE"));
        database.complete();
        assertStatus(VERIFIED, result, "LOGIN", "CONNECTION_DATABASE");
        assertStatus(NOT_CHECKED, result, "GAUSSDB_SOURCE_MODE", "SOURCE_CDC");
        assertEquals("GAUSSDB_SOURCE_SNAPSHOT_ONLY", find(result, "GAUSSDB_SOURCE_MODE").evidence());
    }

    @Test void unsupportedOrMalformedRequestsNeverIssueSql() {
        var database = new Database();
        assertFalse(ConnectionRoleChecks.supports("GAUSS_POSTGRESQL"));
        var httpProfiles = io.github.rivomesh.cdc.CatalogSnapshots.catalogProducts().stream()
                .filter(io.github.rivomesh.cdc.CatalogSnapshots::httpWorkspaceProfile).toList();
        assertFalse(httpProfiles.isEmpty());
        for (String product : httpProfiles) {
            assertFalse(ConnectionRoleChecks.supports(product));
            assertThrows(IllegalArgumentException.class,
                    () -> ConnectionRoleChecks.inspect(product, SOURCE, database.connect(), null, null, null));
        }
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

    private static void assertStatus(Status expected, List<Check> checks,
                                     String... ids) {
        for (String id : ids) assertEquals(expected, find(checks, id).status(), id);
    }

    private static Check find(List<Check> checks, String id) {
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
