package io.github.rivomesh.platform;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/** Read-only observations about a caller-owned JDBC session. Each result describes one observed prerequisite. */
final class ConnectionRoleChecks {
    enum Role { SOURCE, DESTINATION }
    enum Status { VERIFIED, FAILED, UNKNOWN, NOT_CHECKED }

    record Check(String id, Status status, String evidence, String remedy) {}

    private record MysqlLogs(Boolean enabled, String format, String rowImage, String gtidMode, String gtidConsistency) {}
    private record PgSource(String wal, Boolean recovery, Boolean replicationRole, Integer version, String encoding) {}
    private record OracleLogs(String mode, String databaseRole, String openMode, String force, String supplemental) {}
    private record SqlServerSource(Boolean cdc, Integer snapshot, Boolean readOnly) {}

    private static final String DATABASE = "CONNECTION_DATABASE";
    private static final String CATALOG = "DESTINATION_CATALOG";
    private static final String CHECK_ACCESS = "REVIEW_METADATA_ACCESS";
    private static final String CHECK_DATABASE = "REVIEW_CONNECTION_DATABASE";
    private static final String CHECK_SOURCE_READ = "VERIFY_SELECTED_SOURCE_TABLE_READ";
    private static final String CHECK_SOURCE_CDC = "VERIFY_SELECTED_SOURCE_CAPTURE_PROFILE";
    private static final String CHECK_SCHEMA = "REVIEW_DESTINATION_SCHEMA_VISIBILITY";
    private static final long BUDGET_NANOS = TimeUnit.SECONDS.toNanos(5);

    private ConnectionRoleChecks() {}

    static boolean supports(String product) {
        return "MYSQL".equals(product) || "POSTGRESQL".equals(product)
                || "ORACLE".equals(product) || "SQLSERVER".equals(product);
    }

    /**
     * The database name is the selected session database, or connected Oracle container.
     * A MySQL connection may have no default database. Destination names use the product catalog semantics.
     * The caller supplies a dedicated open connection with driver network timeouts and an overall request deadline.
     */
    static List<Check> inspect(String product, Role role, Connection connection, String expectedDatabase,
                               String businessSchema, String managedSchema) {
        if (!supports(product) || role == null || connection == null) {
            throw new IllegalArgumentException("CONNECTION_ROLE_PROFILE_UNAVAILABLE");
        }
        validateScope(expectedDatabase);
        validateScope(businessSchema);
        validateScope(managedSchema);

        var read = new Reader(product, connection);
        var checks = new ArrayList<Check>();
        Check login = login(connection);
        checks.add(login);
        Observation<String> database = login.status() == Status.VERIFIED ? readDatabase(read)
                : new Observation<>(null, "METADATA_CONNECTION_UNAVAILABLE");
        Check scope = database(product, expectedDatabase, database);
        checks.add(scope);
        boolean scopeObserved = login.status() == Status.VERIFIED
                && (expectedDatabase == null || scope.status() == Status.VERIFIED);
        if (role == Role.SOURCE) {
            checks.add(notChecked("SOURCE_READ", "SOURCE_TABLE_READ_NOT_ATTEMPTED", CHECK_SOURCE_READ));
            if (scopeObserved) {
                switch (product) {
                    case "MYSQL" -> mysqlSource(read, checks);
                    case "POSTGRESQL" -> postgresSource(read, checks);
                    case "ORACLE" -> oracleSource(read, database, checks);
                    case "SQLSERVER" -> sqlServerSource(read, checks);
                    default -> throw new AssertionError(product);
                }
            }
            // The observations can rule out a profile. They cannot qualify capture, retention, or recovery.
            if (checks.stream().anyMatch(check -> check.status() == Status.FAILED)) {
                checks.add(new Check("SOURCE_CDC", Status.FAILED, "CAPTURE_PREREQUISITE_FAILED", CHECK_SOURCE_CDC));
            } else if (!scopeObserved) {
                checks.add(unknown("SOURCE_CDC", "DATABASE_SCOPE_UNVERIFIED", CHECK_DATABASE));
            } else {
                checks.add(notChecked("SOURCE_CDC", "CHANGE_STREAM_NOT_ATTEMPTED", CHECK_SOURCE_CDC));
            }
        } else {
            destination(read, checks, scopeObserved, businessSchema, managedSchema);
        }
        return List.copyOf(checks);
    }

    private static Check login(Connection connection) {
        try {
            return check("LOGIN", !connection.isClosed(), "JDBC_SESSION_OPENED", "JDBC_SESSION_CLOSED",
                    "REVIEW_CONNECTION_LOGIN");
        } catch (SQLException failure) {
            return unknown("LOGIN", "JDBC_SESSION_STATUS_UNAVAILABLE", "REVIEW_CONNECTION_LOGIN");
        }
    }

    private static Observation<String> readDatabase(Reader read) {
        return read.one(switch (read.product) {
            case "MYSQL" -> "SELECT DATABASE()";
            case "POSTGRESQL" -> "SELECT pg_catalog.current_database()";
            case "ORACLE" -> "SELECT SYS_CONTEXT('USERENV','CON_NAME') FROM SYS.DUAL";
            case "SQLSERVER" -> "SELECT DB_NAME()";
            default -> throw new AssertionError(read.product);
        }, row -> row.getString(1));
    }

    private static void mysqlSource(Reader read, List<Check> checks) {
        var probe = read.one("""
                SELECT @@global.log_bin, @@global.binlog_format, @@global.binlog_row_image,
                       @@global.gtid_mode, @@global.enforce_gtid_consistency
                """, row -> new MysqlLogs(bool(row, 1), row.getString(2), row.getString(3), row.getString(4), row.getString(5)));
        var logs = probe.value();
        checks.add(observed("MYSQL_BINARY_LOG", probe, logs == null ? null : logs.enabled(),
                "MYSQL_BINARY_LOG_ENABLED", "MYSQL_BINARY_LOG_DISABLED", "ENABLE_MYSQL_BINARY_LOG"));
        checks.add(observed("MYSQL_ROW_FORMAT", probe, logs == null ? null : equal("ROW", logs.format()),
                "MYSQL_ROW_FORMAT_OBSERVED", "MYSQL_ROW_FORMAT_MISMATCH", "ENABLE_MYSQL_ROW_FORMAT"));
        checks.add(observed("MYSQL_FULL_ROW_IMAGE", probe, logs == null ? null : equal("FULL", logs.rowImage()),
                "MYSQL_FULL_ROW_IMAGE_OBSERVED", "MYSQL_FULL_ROW_IMAGE_MISMATCH", "ENABLE_MYSQL_FULL_ROW_IMAGE"));
        checks.add(observed("MYSQL_GTID", probe, logs == null ? null
                : all(equal("ON", logs.gtidMode()), equal("ON", logs.gtidConsistency())),
                "MYSQL_GTID_AND_CONSISTENCY_ENABLED", "MYSQL_GTID_OR_CONSISTENCY_DISABLED", "ENABLE_MYSQL_GTID"));
    }

    private static void postgresSource(Reader read, List<Check> checks) {
        var probe = read.one("""
                SELECT pg_catalog.current_setting('wal_level'), pg_catalog.pg_is_in_recovery(),
                       r.rolreplication OR r.rolsuper,
                       pg_catalog.current_setting('server_version_num')::pg_catalog.int4,
                       pg_catalog.current_setting('server_encoding')
                FROM pg_catalog.pg_roles r WHERE r.rolname = SESSION_USER
                """, row -> new PgSource(row.getString(1), bool(row, 2), bool(row, 3), integer(row, 4), row.getString(5)));
        var source = probe.value();
        checks.add(observed("POSTGRESQL_LOGICAL_WAL", probe, source == null ? null : equal("logical", source.wal()),
                "POSTGRESQL_LOGICAL_WAL_OBSERVED", "POSTGRESQL_WAL_LEVEL_MISMATCH", "ENABLE_POSTGRESQL_LOGICAL_WAL"));
        checks.add(observed("POSTGRESQL_PRIMARY", probe, source == null || source.recovery() == null ? null : !source.recovery(),
                "POSTGRESQL_SERVER_OUT_OF_RECOVERY", "POSTGRESQL_SERVER_IN_RECOVERY", "SELECT_POSTGRESQL_PRIMARY"));
        checks.add(observed("POSTGRESQL_REPLICATION_ROLE", probe, source == null ? null : source.replicationRole(),
                "POSTGRESQL_REPLICATION_OR_SUPERUSER", "POSTGRESQL_REPLICATION_ROLE_MISSING", "REVIEW_POSTGRESQL_REPLICATION_ROLE"));
        checks.add(observed("POSTGRESQL_SOURCE_VERSION", probe, source == null || source.version() == null
                ? null : source.version() >= 170000 && source.version() < 190000,
                "POSTGRESQL_SOURCE_MAJOR_SUPPORTED", "POSTGRESQL_SOURCE_MAJOR_UNSUPPORTED", "SELECT_SUPPORTED_POSTGRESQL_SOURCE"));
        checks.add(observed("POSTGRESQL_UTF8", probe, source == null ? null : equal("UTF8", source.encoding()),
                "POSTGRESQL_UTF8_OBSERVED", "POSTGRESQL_ENCODING_MISMATCH", "SELECT_POSTGRESQL_UTF8_DATABASE"));
    }

    private static void oracleSource(Reader read, Observation<String> database, List<Check> checks) {
        Check root = observed("ORACLE_CDB_ROOT", database, equal("CDB$ROOT", database.value()),
                "ORACLE_ROOT_CONTAINER_OBSERVED", "ORACLE_ROOT_CONTAINER_MISMATCH", "SELECT_ORACLE_ROOT_CONNECTION");
        checks.add(root);
        var archiveConfig = read.one("""
                SELECT log_mode, database_role, open_mode, force_logging, supplemental_log_data_min
                FROM SYS.V_$DATABASE
                """, row -> new OracleLogs(row.getString(1), row.getString(2), row.getString(3), row.getString(4), row.getString(5)));
        var logs = archiveConfig.value();
        checks.add(observed("ORACLE_ARCHIVELOG_PRIMARY", archiveConfig, logs == null ? null
                : all(equal("ARCHIVELOG", logs.mode()), equal("PRIMARY", logs.databaseRole()), equal("READ WRITE", logs.openMode())),
                "ORACLE_ARCHIVELOG_PRIMARY_OBSERVED", "ORACLE_ARCHIVELOG_PRIMARY_REQUIREMENT_MISSING", "REVIEW_ORACLE_ARCHIVELOG_PRIMARY"));
        checks.add(observed("ORACLE_FORCE_SUPPLEMENTAL_LOGGING", archiveConfig,
                logs == null ? null : all(equal("YES", logs.force()), oracleSupplemental(logs.supplemental())),
                "ORACLE_FORCE_AND_MINIMUM_SUPPLEMENTAL_LOGGING_ENABLED", "ORACLE_FORCE_OR_SUPPLEMENTAL_LOGGING_MISSING",
                "REVIEW_ORACLE_FORCE_SUPPLEMENTAL_LOGGING"));
        var privilege = read.one("""
                SELECT CASE WHEN SYS_CONTEXT('USERENV','ISDBA') = 'TRUE'
                       OR EXISTS (SELECT 1 FROM SYS.SESSION_PRIVS WHERE privilege = 'LOGMINING')
                       THEN 1 ELSE 0 END FROM SYS.DUAL
                """, row -> bool(row, 1));
        checks.add(observed("ORACLE_LOGMINER_PRIVILEGE", privilege, privilege.value(),
                "ORACLE_LOGMINING_OR_SYSDBA", "ORACLE_LOGMINING_PRIVILEGE_MISSING", "REVIEW_ORACLE_LOGMINING_PRIVILEGE"));
        var procedure = read.one("""
                SELECT 1 FROM SYS.ALL_PROCEDURES
                WHERE owner = 'SYS' AND object_name = 'DBMS_LOGMNR' AND procedure_name = 'START_LOGMNR' AND ROWNUM = 1
                """, row -> true);
        checks.add(observed("ORACLE_LOGMINER_METADATA", procedure, procedure.value(),
                "ORACLE_LOGMINER_PROCEDURE_VISIBLE", "ORACLE_LOGMINER_PROCEDURE_UNAVAILABLE", CHECK_ACCESS));
        var archive = read.one("""
                SELECT 1 FROM SYS.V_$ARCHIVED_LOG
                WHERE archived = 'YES' AND status = 'A' AND deleted = 'NO' AND name IS NOT NULL AND ROWNUM = 1
                """, row -> true);
        checks.add(observed("ORACLE_ARCHIVE_METADATA", archive, archive.value(),
                "ORACLE_AVAILABLE_ARCHIVE_RECORD_OBSERVED", "ORACLE_AVAILABLE_ARCHIVE_RECORD_NOT_OBSERVED", "REVIEW_ORACLE_ARCHIVE_RETENTION"));
    }

    private static void sqlServerSource(Reader read, List<Check> checks) {
        var probe = read.one("""
                SELECT is_cdc_enabled, snapshot_isolation_state, is_read_only
                FROM sys.databases WHERE database_id = DB_ID()
                """, row -> new SqlServerSource(bool(row, 1), integer(row, 2), bool(row, 3)));
        var source = probe.value();
        checks.add(observed("SQLSERVER_DATABASE_CDC", probe, source == null ? null : source.cdc(),
                "SQLSERVER_DATABASE_CDC_ENABLED", "SQLSERVER_DATABASE_CDC_DISABLED", "ENABLE_SQLSERVER_DATABASE_CDC"));
        checks.add(observed("SQLSERVER_SNAPSHOT_ISOLATION", probe, source == null || source.snapshot() == null
                ? null : source.snapshot() == 1,
                "SQLSERVER_SNAPSHOT_ISOLATION_ENABLED", "SQLSERVER_SNAPSHOT_ISOLATION_UNAVAILABLE", "ENABLE_SQLSERVER_SNAPSHOT_ISOLATION"));
        checks.add(observed("SQLSERVER_WRITABLE_DATABASE", probe, source == null || source.readOnly() == null
                ? null : !source.readOnly(),
                "SQLSERVER_DATABASE_READ_WRITE", "SQLSERVER_DATABASE_READ_ONLY", "SELECT_SQLSERVER_WRITABLE_DATABASE"));
    }

    private static void destination(Reader read, List<Check> checks, boolean scopeObserved, String business, String managed) {
        if (scopeObserved) {
            destinationMetadata(read, checks, business, managed);
        } else {
            for (String id : List.of(CATALOG, "DESTINATION_BUSINESS_SCHEMA", "DESTINATION_MANAGED_SCHEMA")) {
                checks.add(notChecked(id, "DATABASE_SCOPE_UNVERIFIED", CHECK_DATABASE));
            }
        }
        checks.add(notChecked("DESTINATION_DDL", "DESTINATION_DDL_NOT_ATTEMPTED", "VERIFY_DESTINATION_DDL_PROFILE"));
        checks.add(notChecked("DESTINATION_WRITE", "DESTINATION_WRITE_NOT_ATTEMPTED", "VERIFY_DESTINATION_WRITE_PROFILE"));
        checks.add(notChecked("DESTINATION_RECEIPT", "DESTINATION_RECEIPT_NOT_ATTEMPTED", "VERIFY_DESTINATION_RECEIPT_PROFILE"));
    }

    private static void destinationMetadata(Reader read, List<Check> checks, String business, String managed) {
        var catalog = read.one(switch (read.product) {
            case "MYSQL" -> "SELECT 1 FROM information_schema.SCHEMATA LIMIT 1";
            case "POSTGRESQL" -> "SELECT 1 FROM pg_catalog.pg_namespace LIMIT 1";
            case "ORACLE" -> "SELECT 1 FROM SYS.ALL_USERS WHERE ROWNUM = 1";
            case "SQLSERVER" -> "SELECT TOP (1) 1 FROM sys.schemas";
            default -> throw new AssertionError(read.product);
        }, row -> true);
        checks.add(observed(CATALOG, catalog, catalog.value(), "DESTINATION_CATALOG_ROW_VISIBLE",
                "DESTINATION_CATALOG_UNAVAILABLE", CHECK_ACCESS));
        checks.add(schema(read, "DESTINATION_BUSINESS_SCHEMA", business));
        checks.add(schema(read, "DESTINATION_MANAGED_SCHEMA", managed));
    }

    private static Check schema(Reader read, String id, String name) {
        if (name == null) return notChecked(id, "DESTINATION_SCHEMA_NOT_SELECTED", "SELECT_DESTINATION_SCHEMA");
        String sql = switch (read.product) {
            case "MYSQL" -> "SELECT 1 FROM information_schema.SCHEMATA WHERE CAST(SCHEMA_NAME AS BINARY) = CAST(? AS BINARY) LIMIT 1";
            case "POSTGRESQL" -> """
                    SELECT pg_catalog.has_schema_privilege(oid, 'USAGE')
                    FROM pg_catalog.pg_namespace WHERE nspname = ? LIMIT 1
                    """;
            case "ORACLE" -> "SELECT 1 FROM SYS.ALL_OBJECTS WHERE owner = ? AND ROWNUM = 1";
            case "SQLSERVER" -> "SELECT TOP (1) 1 FROM sys.schemas WHERE name = ?";
            default -> throw new AssertionError(read.product);
        };
        if ("POSTGRESQL".equals(read.product)) {
            var usage = read.one(sql, row -> bool(row, 1), name);
            return observed(id, usage, usage.value(), "DESTINATION_SCHEMA_USAGE_OBSERVED",
                    "DESTINATION_SCHEMA_USAGE_DENIED", "REVIEW_DESTINATION_SCHEMA_USAGE");
        }
        var visible = read.one(sql, row -> true, name);
        return observed(id, visible, visible.value(), "DESTINATION_SCHEMA_METADATA_VISIBLE",
                "DESTINATION_SCHEMA_METADATA_UNAVAILABLE", CHECK_SCHEMA);
    }

    private static Check database(String product, String expected, Observation<String> database) {
        if (database.failure() != null) return unknown(DATABASE, database.failure(), CHECK_DATABASE);
        String actual = database.value();
        if (actual == null || actual.isBlank()) {
            if ("MYSQL".equals(product) && expected == null) {
                return notChecked(DATABASE, "MYSQL_DEFAULT_DATABASE_NOT_SELECTED", "SELECT_DATABASE_IF_REQUIRED");
            }
            if ("MYSQL".equals(product)) return check(DATABASE, false, "DATABASE_MATCHED", "DATABASE_MISMATCHED", CHECK_DATABASE);
            return unknown(DATABASE, "DATABASE_SCOPE_UNAVAILABLE", CHECK_DATABASE);
        }
        if (expected == null) return check(DATABASE, true, "CONNECTED_DATABASE_OBSERVED", "DATABASE_SCOPE_UNAVAILABLE", CHECK_DATABASE);
        return check(DATABASE, expected.equals(actual), "DATABASE_MATCHED", "DATABASE_MISMATCHED", CHECK_DATABASE);
    }

    private static Check observed(String id, Observation<?> observation, Boolean valid, String positive,
                                  String negative, String remedy) {
        if (observation.failure() != null) return unknown(id, observation.failure(), remedy);
        if (valid == null) return unknown(id, "METADATA_VALUE_UNAVAILABLE", remedy);
        return check(id, valid, positive, negative, remedy);
    }

    private static Check check(String id, boolean valid, String positive, String negative, String remedy) {
        return valid ? new Check(id, Status.VERIFIED, positive, null) : new Check(id, Status.FAILED, negative, remedy);
    }

    private static Check unknown(String id, String evidence, String remedy) {
        return new Check(id, Status.UNKNOWN, evidence, remedy);
    }

    private static Check notChecked(String id, String evidence, String remedy) {
        return new Check(id, Status.NOT_CHECKED, evidence, remedy);
    }

    private static Boolean bool(ResultSet row, int index) throws SQLException {
        boolean value = row.getBoolean(index);
        return row.wasNull() ? null : value;
    }

    private static Integer integer(ResultSet row, int index) throws SQLException {
        int value = row.getInt(index);
        return row.wasNull() ? null : value;
    }

    private static Boolean equal(String expected, String actual) {
        return actual == null ? null : expected.equalsIgnoreCase(actual);
    }

    private static Boolean all(Boolean... conditions) {
        boolean incomplete = false;
        for (Boolean condition : conditions) {
            if (Boolean.FALSE.equals(condition)) return false;
            if (condition == null) incomplete = true;
        }
        return incomplete ? null : Boolean.TRUE;
    }

    private static Boolean oracleSupplemental(String actual) {
        return actual == null ? null : "YES".equalsIgnoreCase(actual) || "IMPLICIT".equalsIgnoreCase(actual);
    }

    private static void validateScope(String scope) {
        if (scope != null && (scope.isBlank() || scope.length() > 256
                || scope.codePointCount(0, scope.length()) > 128 || scope.chars().anyMatch(Character::isISOControl))) {
            throw new IllegalArgumentException("CONNECTION_ROLE_SCOPE_INVALID");
        }
    }

    @FunctionalInterface
    private interface ReadRow<T> {
        T read(ResultSet row) throws SQLException;
    }

    private record Observation<T>(T value, String failure) {}

    private record Reader(String product, Connection connection, long deadline) {
        private Reader(String product, Connection connection) {
            this(product, connection, System.nanoTime() + BUDGET_NANOS);
        }

        private <T> Observation<T> one(String sql, ReadRow<T> mapper, String... parameters) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0 || Thread.currentThread().isInterrupted()) {
                return new Observation<>(null, "METADATA_DEADLINE_EXCEEDED");
            }
            try (var statement = connection.prepareStatement(sql)) {
                int timeout = (int) Math.min(2, TimeUnit.NANOSECONDS.toSeconds(remaining - 1) + 1);
                statement.setQueryTimeout(timeout);
                statement.setMaxRows(1);
                for (int i = 0; i < parameters.length; i++) statement.setString(i + 1, parameters[i]);
                try (var result = statement.executeQuery()) {
                    if (!result.next()) return new Observation<>(null, "METADATA_ROW_NOT_VISIBLE");
                    return new Observation<>(mapper.read(result), null);
                }
            } catch (SQLException failure) {
                return new Observation<>(null, safeError(failure));
            }
        }

        private String safeError(SQLException failure) {
            String state = failure.getSQLState();
            int code = failure.getErrorCode();
            if (failure instanceof SQLTimeoutException || "57014".equals(state) || "HYT00".equals(state)
                    || "HYT01".equals(state) || ("MYSQL".equals(product) && code == 3024)
                    || ("ORACLE".equals(product) && code == 1013)) return "METADATA_DEADLINE_EXCEEDED";
            if ("42501".equals(state) || ("MYSQL".equals(product) && (code == 1044 || code == 1142 || code == 1143))
                    || ("ORACLE".equals(product) && code == 1031)
                    || ("SQLSERVER".equals(product) && (code == 229 || code == 916))) return "METADATA_ACCESS_DENIED";
            if (state != null && state.startsWith("08")) return "METADATA_CONNECTION_UNAVAILABLE";
            return "METADATA_UNAVAILABLE";
        }
    }
}
