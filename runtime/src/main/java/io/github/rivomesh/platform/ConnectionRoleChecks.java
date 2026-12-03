package io.github.rivomesh.platform;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.github.rivomesh.cdc.GaussTargetProfile;
import io.github.rivomesh.cdc.MysqlVariantProfile;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.concurrent.TimeUnit;

/** Read-only observations about a caller-owned JDBC session. Each result describes one observed prerequisite. */
final class ConnectionRoleChecks {
    enum Role { SOURCE, DESTINATION }
    enum Status { VERIFIED, FAILED, UNKNOWN, NOT_CHECKED }

    record Check(String id, Status status, String evidence, String remedy,
                 @JsonInclude(JsonInclude.Include.NON_EMPTY) Map<String, String> details,
                 @JsonInclude(JsonInclude.Include.NON_EMPTY) List<String> verificationSql) {
        Check(String id, Status status, String evidence, String remedy) {
            this(id, status, evidence, remedy, Map.of(), List.of());
        }

        Check withVerification(Map<String, String> values, String... sql) {
            return new Check(id, status, evidence, remedy, Map.copyOf(values), List.of(sql));
        }
    }

    private record MysqlLogs(Boolean enabled, String format, String rowImage, String gtidMode, String gtidConsistency) {}
    private record PgSource(String wal, Boolean recovery, Boolean replicationRole, Integer version, String encoding) {}
    private record OpenGaussSource(String compatibility, String encoding, String wal, String subscription, Boolean recovery) {}
    private record GaussWal(String level, String slots, String senders) {}
    private record OracleLogs(String mode, String databaseRole, String openMode, String force, String supplemental) {}
    private record SqlServerSource(Boolean cdc, Integer snapshot, Boolean readOnly) {}

    private static final String DATABASE = "CONNECTION_DATABASE";
    private static final String CATALOG = "DESTINATION_CATALOG";
    private static final String CHECK_ACCESS = "REVIEW_METADATA_ACCESS";
    private static final String CHECK_DATABASE = "REVIEW_CONNECTION_DATABASE";
    private static final String CHECK_SOURCE_READ = "VERIFY_SELECTED_SOURCE_TABLE_READ";
    private static final String CHECK_SOURCE_CDC = "VERIFY_SELECTED_SOURCE_CAPTURE_PROFILE";
    private static final String CHECK_SCHEMA = "REVIEW_DESTINATION_SCHEMA_VISIBILITY";
    private static final Pattern GAUSS_KERNEL_VERSION =
            Pattern.compile("GaussDB Kernel ([A-Za-z0-9._-]{1,64})(?= )");
    private static final long BUDGET_NANOS = TimeUnit.SECONDS.toNanos(5);

    private ConnectionRoleChecks() {}

    static boolean supports(String product) {
        return "MYSQL".equals(product) || "POSTGRESQL".equals(product)
                || "ORACLE".equals(product) || "SQLSERVER".equals(product) || "OPENGAUSS".equals(product)
                || "GAUSSDB".equals(product) || "PERCONA_SERVER".equals(product) || snapshotOnlyJdbc(product);
    }

    private static boolean snapshotOnlyJdbc(String product) {
        return Set.of("KINGBASE", "DM", "IBM_DB2", "POLARDB", "MARIADB", "TIDB", "DORIS", "OCEANBASE", "GBASE_8C", "GREENPLUM", "CLOUDBERRY", "STARROCKS").contains(product);
    }

    /**
     * The database name is the selected session database, or connected Oracle container.
     * A MySQL connection may have no default database. Destination names use the product catalog semantics.
     * The caller supplies a dedicated open connection with driver network timeouts and an overall request deadline.
     */
    static List<Check> inspect(String product, Role role, Connection connection, String expectedDatabase,
                               String businessSchema, String managedSchema) {
        return inspect(product, role, connection, expectedDatabase, businessSchema, managedSchema, null);
    }

    static List<Check> inspect(String product, Role role, Connection connection, String expectedDatabase,
                               String businessSchema, String managedSchema, Map<String, String> gaussProfile) {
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
        String topology = gaussProfile == null ? null : gaussProfile.get("topology");
        boolean centralizedGauss = "CENTRALIZED".equals(topology);
        boolean directGaussDataNode = "DISTRIBUTED_DN".equals(topology);
        boolean unresolvedGauss = "UNCONFIRMED".equals(topology);
        if (centralizedGauss || unresolvedGauss) {
            checks.add(new Check("CONNECTION_PRODUCT_PROFILE", Status.VERIFIED, "GAUSSDB_ENGINE_OBSERVED", null));
            checks.add(gaussTopology(gaussProfile));
        }
        Observation<String> database = login.status() == Status.VERIFIED ? readDatabase(read)
                : new Observation<>(null, "METADATA_CONNECTION_UNAVAILABLE");
        Check scope = database(product, expectedDatabase, database);
        checks.add(scope);
        boolean scopeObserved = login.status() == Status.VERIFIED
                && (expectedDatabase == null || scope.status() == Status.VERIFIED);
        boolean distributedGauss = "DISTRIBUTED".equals(topology);
        if (role == Role.SOURCE) {
            checks.add(notChecked("SOURCE_READ", "SOURCE_TABLE_READ_NOT_ATTEMPTED", CHECK_SOURCE_READ));
            if (scopeObserved && !snapshotOnlyJdbc(product)) {
                switch (product) {
                    case "MYSQL", "PERCONA_SERVER" -> mysqlSource(read, checks);
                    case "POSTGRESQL" -> postgresSource(read, checks);
                    case "OPENGAUSS" -> openGaussSource(read, checks);
                    case "GAUSSDB" -> {
                        if (distributedGauss) {
                            distributedGaussSource(read, checks, gaussProfile);
                        } else if (directGaussDataNode) {
                            checks.add(new Check("GAUSSDB_DATA_NODE", Status.VERIFIED, "GAUSSDB_DATA_NODE_OBSERVED", null)
                                    .withVerification(Map.of("dataNode", gaussProfile.get("dataNode")),
                                            GaussTargetProfile.DATA_NODE_TOPOLOGY_SQL));
                            gaussLogicalSettings(read, checks, "DN");
                        } else if (centralizedGauss) {
                            var snapshot = read.one(GaussTargetProfile.CENTRALIZED_SNAPSHOT_SQL,
                                    row -> GaussTargetProfile.supportsCentralizedSnapshot(gaussProfile, row.getString(1),
                                            row.getString(2), bool(row, 3)));
                            checks.add(observed("GAUSSDB_SOURCE_MODE", snapshot, snapshot.value(),
                                    "GAUSSDB_CENTRALIZED_SNAPSHOT_SUPPORTED", GaussTargetProfile.CENTRALIZED_SOURCE_UNQUALIFIED,
                                    "REVIEW_GAUSSDB_CENTRALIZED_SOURCE_SUPPORT")
                                    .withVerification(Map.of(), GaussTargetProfile.CENTRALIZED_SNAPSHOT_SQL));
                            gaussLogicalSettings(read, checks, "CENTRALIZED");
                        } else if (!unresolvedGauss) {
                            checks.add(notChecked("GAUSSDB_SOURCE_MODE", "GAUSSDB_SOURCE_SNAPSHOT_ONLY", CHECK_SOURCE_READ));
                        }
                    }
                    case "ORACLE" -> oracleSource(read, database, checks);
                    case "SQLSERVER" -> sqlServerSource(read, checks);
                    default -> throw new AssertionError(product);
                }
            }
            // The observations can rule out a profile. They cannot qualify capture, retention, or recovery.
            if (scopeObserved && distributedGauss) {
                checks.add(notChecked("SOURCE_CDC", "GAUSSDB_DISTRIBUTED_CAPTURE_NOT_ATTEMPTED",
                        "QUALIFY_GAUSSDB_DISTRIBUTED_CAPTURE"));
            } else if (scopeObserved && directGaussDataNode) {
                checks.add(notChecked("SOURCE_CDC", "GAUSSDB_DN_CAPTURE_NOT_ATTEMPTED", "QUALIFY_GAUSSDB_DN_CAPTURE"));
            } else if (scopeObserved && centralizedGauss) {
                checks.add(notChecked("SOURCE_CDC", "GAUSSDB_CENTRALIZED_CAPTURE_NOT_ATTEMPTED",
                        "QUALIFY_GAUSSDB_CENTRALIZED_CAPTURE"));
            } else if (scopeObserved && unresolvedGauss) {
                checks.add(notChecked("SOURCE_CDC", "GAUSSDB_CAPTURE_TOPOLOGY_NOT_CONFIRMED", "REVIEW_GAUSSDB_TOPOLOGY"));
            } else if (scopeObserved && snapshotOnlyJdbc(product)) {
                checks.add(notChecked("SOURCE_CDC", "JDBC_SOURCE_SNAPSHOT_ONLY", "SELECT_SNAPSHOT_ONLY_MODE"));
            } else if (checks.stream().anyMatch(check -> check.status() == Status.FAILED)) {
                checks.add(new Check("SOURCE_CDC", Status.FAILED, "CAPTURE_PREREQUISITE_FAILED", CHECK_SOURCE_CDC));
            } else if (!scopeObserved) {
                checks.add(unknown("SOURCE_CDC", "DATABASE_SCOPE_UNVERIFIED", CHECK_DATABASE));
            } else {
                checks.add(notChecked("SOURCE_CDC", "GAUSSDB".equals(product)
                        ? "GAUSSDB_SOURCE_SNAPSHOT_ONLY" : "CHANGE_STREAM_NOT_ATTEMPTED", CHECK_SOURCE_CDC));
            }
        } else {
            if ("POLARDB".equals(product) && login.status() == Status.VERIFIED) checks.add(polarDbPrimary(read));
            destination(read, checks, scopeObserved, businessSchema, managedSchema);
        }
        return List.copyOf(checks);
    }

    static Check polarDbIdentity(String version) {
        var details = version == null || version.isBlank() ? Map.<String, String>of() : Map.of("serverVersion", version);
        return new Check("CONNECTION_PRODUCT_PROFILE", Status.VERIFIED, "POLARDB_ENGINE_OBSERVED", null)
                .withVerification(details, MysqlVariantProfile.POLARDB_VERSION_SQL);
    }

    private static Check polarDbPrimary(Reader read) {
        var primary = read.one(MysqlVariantProfile.POLARDB_READ_ONLY_SQL, row -> {
            Boolean readOnly = bool(row, 1);
            return readOnly == null ? null : !readOnly;
        });
        return observed("POLARDB_PRIMARY", primary, primary.value(), "POLARDB_WRITABLE_ENDPOINT_OBSERVED",
                MysqlVariantProfile.POLARDB_PRIMARY_ENDPOINT_REQUIRED, "REVIEW_POLARDB_PRIMARY_ENDPOINT")
                .withVerification(Map.of(), MysqlVariantProfile.POLARDB_READ_ONLY_SQL);
    }

    static Check oceanBaseIdentity(String version) {
        return new Check("CONNECTION_PRODUCT_PROFILE", Status.VERIFIED, "OCEANBASE_MYSQL_USER_TENANT_OBSERVED", null)
                .withVerification(Map.of("serverVersion", version), io.github.rivomesh.cdc.OceanBaseProfile.IDENTITY_SQL);
    }

    static Check vendorIdentity(String product, String version) {
        return switch (product) {
            case "POLARDB" -> polarDbIdentity(version);
            case "OCEANBASE" -> oceanBaseIdentity(version);
            case "GBASE_8C" -> new Check("CONNECTION_PRODUCT_PROFILE", Status.VERIFIED, "GBASE8C_PG_UTF8_OBSERVED", null)
                    .withVerification(Map.of("serverVersion", version), "SELECT version()", "SHOW sql_compatibility", "SHOW server_encoding");
            case "STARROCKS" -> new Check("CONNECTION_PRODUCT_PROFILE", Status.VERIFIED,
                    "STARROCKS_ENGINE_OBSERVED", null).withVerification(Map.of("serverVersion", version),
                            "SELECT current_version(), @@version_comment");
            case "GREENPLUM", "CLOUDBERRY" -> new Check("CONNECTION_PRODUCT_PROFILE", Status.VERIFIED,
                    "MPP_ENGINE_OBSERVED", null).withVerification(Map.of("serverVersion", version), "SELECT pg_catalog.version()");
            default -> throw new IllegalArgumentException("CONNECTION_ROLE_PROFILE_UNAVAILABLE");
        };
    }

    static List<Check> inspectJournal(String product, Connection connection, String namespace, String version) {
        var checks = new ArrayList<Check>();
        Check login = login(connection);
        checks.add(login);
        if (login.status() == Status.VERIFIED) {
            boolean polar = "POLARDB".equals(product);
            if ("POSTGRESQL".equals(product)) {
                try {
                    var provider = io.github.rivomesh.cdc.JournalStores.require(product);
                    var observed = provider.inspect(connection);
                    provider.requireCurrentLayout(connection, namespace);
                    checks.add(check("POSTGRESQL_JOURNAL_PROFILE", observed.writable(), "POSTGRESQL_JOURNAL_PROFILE_OBSERVED",
                            "POSTGRESQL_JOURNAL_PRIMARY_REQUIRED", "REVIEW_CONNECTION_PRODUCT")
                            .withVerification(Map.of("serverVersion", observed.version(), "storageProfile", provider.profile().id()),
                                    "SELECT pg_catalog.pg_is_in_recovery()"));
                } catch (SQLException error) {
                    checks.add(unknown("POSTGRESQL_JOURNAL_PROFILE", "POSTGRESQL_JOURNAL_PROFILE_UNAVAILABLE", "REVIEW_CONNECTION_PRODUCT"));
                } catch (IllegalStateException error) {
                    checks.add(new Check("POSTGRESQL_JOURNAL_PROFILE", Status.FAILED, error.getMessage(), "REVIEW_CONNECTION_PRODUCT"));
                }
            } else {
                checks.add(vendorIdentity(product, version));
            }
            var read = new Reader(product, connection);
            if (polar) checks.add(polarDbPrimary(read));
            checks.add(schema(read, product + "_JOURNAL_DATABASE", namespace));
        }
        checks.add(notChecked(product + "_JOURNAL_WRITE", "JOURNAL_WRITE_NOT_ATTEMPTED", "VERIFY_JOURNAL_GRANTS"));
        return List.copyOf(checks);
    }

    static List<Check> profileUnavailable(Connection connection, String evidence) {
        return List.of(login(connection), unknown("CONNECTION_PRODUCT_PROFILE", evidence, "REVIEW_CONNECTION_PRODUCT"));
    }

    static List<Check> profileMismatch(Connection connection, String expectedProduct) {
        var check = new Check("CONNECTION_PRODUCT_PROFILE", Status.FAILED, "CONNECTION_PROFILE_MISMATCH", "REVIEW_CONNECTION_PRODUCT");
        Map<String, String> details = Map.of("expectedProduct", expectedProduct);
        check = switch (expectedProduct) {
            case "DM", "IBM_DB2" -> check.withVerification(details);
            case "POLARDB" -> check.withVerification(details, MysqlVariantProfile.POLARDB_VERSION_SQL);
            case "GBASE_8C" -> check.withVerification(details, "SELECT version()", "SHOW sql_compatibility", "SHOW server_encoding");
            case "OCEANBASE" -> new Check("CONNECTION_PRODUCT_PROFILE", Status.FAILED,
                    io.github.rivomesh.cdc.OceanBaseProfile.USER_TENANT_REQUIRED, "REVIEW_CONNECTION_PRODUCT")
                    .withVerification(details, io.github.rivomesh.cdc.OceanBaseProfile.IDENTITY_SQL);
            case "MARIADB", "PERCONA_SERVER", "TIDB", "DORIS" -> check.withVerification(details, "SELECT VERSION()");
            default -> check.withVerification(details, GaussTargetProfile.SERVER_VERSION_SQL);
        };
        return List.of(login(connection), check);
    }

    private static Check gaussTopology(Map<String, String> profile) {
        boolean centralized = "CENTRALIZED".equals(profile.get("topology"));
        var kernel = GAUSS_KERNEL_VERSION.matcher(profile.get("version"));
        Map<String, String> details = new LinkedHashMap<>();
        if (kernel.find()) details.put("kernel", kernel.group(1));
        for (String key : List.of("coordinators", "dataNodes")) {
            String count = profile.get(key);
            if (count != null) details.put(key, count);
        }
        if (centralized) {
            return new Check("GAUSSDB_TOPOLOGY", Status.VERIFIED, "GAUSSDB_CENTRALIZED_OBSERVED", null)
                    .withVerification(details, GaussTargetProfile.SERVER_VERSION_SQL,
                            GaussTargetProfile.COORDINATOR_TOPOLOGY_SQL, GaussTargetProfile.CENTRALIZED_TOPOLOGY_SQL);
        }
        return unknown("GAUSSDB_TOPOLOGY", profile.get("topologyEvidence"), "REVIEW_GAUSSDB_TOPOLOGY")
                .withVerification(details, GaussTargetProfile.SERVER_VERSION_SQL, GaussTargetProfile.COORDINATOR_TOPOLOGY_SQL);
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
            case "MYSQL", "POLARDB", "MARIADB", "PERCONA_SERVER", "TIDB", "DORIS", "OCEANBASE", "STARROCKS" -> "SELECT DATABASE()";
            case "POSTGRESQL", "OPENGAUSS", "GAUSSDB", "KINGBASE", "GBASE_8C", "GREENPLUM", "CLOUDBERRY" -> "SELECT pg_catalog.current_database()";
            case "ORACLE" -> "SELECT SYS_CONTEXT('USERENV','CON_NAME') FROM SYS.DUAL";
            case "SQLSERVER" -> "SELECT DB_NAME()";
            case "DM" -> "SELECT SYS_CONTEXT('USERENV','DB_NAME') FROM DUAL";
            case "IBM_DB2" -> "VALUES CURRENT SERVER";
            default -> throw new AssertionError(read.product);
        }, row -> {
            String name = row.getString(1);
            return name != null && "IBM_DB2".equals(read.product) ? name.stripTrailing() : name;
        });
    }

    private static void distributedGaussSource(Reader read, List<Check> checks, Map<String, String> profile) {
        var kernel = GAUSS_KERNEL_VERSION.matcher(profile.get("version"));
        checks.add(new Check("GAUSSDB_COORDINATOR", Status.VERIFIED, "GAUSSDB_COORDINATOR_OBSERVED", null)
                .withVerification(Map.of("kernel", kernel.find() ? kernel.group(1) : "—",
                                "coordinators", profile.get("coordinators"), "dataNodes", profile.get("dataNodes")),
                        GaussTargetProfile.SERVER_VERSION_SQL, GaussTargetProfile.COORDINATOR_TOPOLOGY_SQL));
        checks.add(check("GAUSSDB_SOURCE_MODE", GaussTargetProfile.supportsDistributedSnapshot(profile),
                "GAUSSDB_DISTRIBUTED_SNAPSHOT_SUPPORTED", GaussTargetProfile.DISTRIBUTED_SOURCE_UNQUALIFIED,
                "REVIEW_GAUSSDB_DISTRIBUTED_SOURCE_SUPPORT"));
        gaussLogicalSettings(read, checks, "COORDINATOR");
    }

    private static void gaussLogicalSettings(Reader read, List<Check> checks, String endpoint) {
        boolean coordinator = "COORDINATOR".equals(endpoint);
        String prefix = "GAUSSDB_" + endpoint;
        String walSql = """
                SELECT pg_catalog.current_setting('wal_level') AS wal_level,
                       pg_catalog.current_setting('max_replication_slots') AS max_replication_slots,
                       pg_catalog.current_setting('max_wal_senders') AS max_wal_senders
                """;
        var wal = read.one(walSql, row -> new GaussWal(row.getString(1), row.getString(2), row.getString(3)));
        var walValues = wal.value();
        var settings = new LinkedHashMap<String, String>();
        if (walValues != null) {
            if (walValues.level() != null) settings.put("walLevel", walValues.level());
            if (walValues.slots() != null) settings.put("slots", walValues.slots());
            if (walValues.senders() != null) settings.put("senders", walValues.senders());
        }
        checks.add(observed(prefix + "_WAL",
                wal, walValues == null ? null : equal("logical", walValues.level()),
                coordinator ? "GAUSSDB_COORDINATOR_LOGICAL_WAL_OBSERVED" : "GAUSSDB_LOGICAL_WAL_OBSERVED",
                coordinator ? "GAUSSDB_COORDINATOR_WAL_LEVEL_MISMATCH" : "GAUSSDB_WAL_LEVEL_MISMATCH",
                "REVIEW_GAUSSDB_LOGICAL_WAL").withVerification(settings, walSql));

        String replicationSql = GaussDbSlotProvision.REPLICATION_PRIVILEGE_SQL;
        var replication = read.one(replicationSql, row -> bool(row, 1));
        var privilege = replication.value();
        checks.add(observed("GAUSSDB_CAPTURE_ROLE", replication, privilege,
                "GAUSSDB_REPLICATION_ATTRIBUTE_OBSERVED", "GAUSSDB_REPLICATION_ATTRIBUTE_MISSING",
                "REVIEW_GAUSSDB_CAPTURE_ROLE").withVerification(
                privilege == null ? Map.of() : Map.of("canCreateSlot", privilege.toString()), replicationSql));

        String slotSql = """
                SELECT count(*) AS logical_slots FROM pg_catalog.pg_replication_slots
                WHERE slot_type = 'logical' AND database = pg_catalog.current_database()
                """;
        var slots = read.one(slotSql, row -> row.getString(1));
        var count = slots.value();
        checks.add(observed(prefix + "_SLOTS",
                slots, count == null ? null : true,
                coordinator ? "GAUSSDB_COORDINATOR_SLOT_CATALOG_OBSERVED" : "GAUSSDB_SLOT_CATALOG_OBSERVED",
                null, "REVIEW_GAUSSDB_SLOT_CATALOG")
                .withVerification(count == null ? Map.of() : Map.of("logicalSlots", count), slotSql));
    }

    private static void openGaussSource(Reader read, List<Check> checks) {
        var probe = read.one("""
                SELECT pg_catalog.current_setting('sql_compatibility'), pg_catalog.current_setting('server_encoding'),
                       pg_catalog.current_setting('wal_level'), pg_catalog.current_setting('enable_subscription'),
                       pg_catalog.pg_is_in_recovery()
                """, row -> new OpenGaussSource(row.getString(1), row.getString(2), row.getString(3),
                        row.getString(4), bool(row, 5)));
        var source = probe.value();
        checks.add(observed("OPENGAUSS_PRIMARY", probe, source == null || source.recovery() == null ? null : !source.recovery(),
                "OPENGAUSS_SERVER_OUT_OF_RECOVERY", "OPENGAUSS_SERVER_IN_RECOVERY", "SELECT_OPENGAUSS_PRIMARY"));
        checks.add(observed("OPENGAUSS_PG_COMPATIBILITY", probe, source == null ? null : equal("PG", source.compatibility()),
                "OPENGAUSS_PG_COMPATIBILITY_OBSERVED", "OPENGAUSS_COMPATIBILITY_MISMATCH", "SELECT_OPENGAUSS_PG_DATABASE"));
        checks.add(observed("OPENGAUSS_UTF8", probe, source == null ? null : equal("UTF8", source.encoding()),
                "OPENGAUSS_UTF8_OBSERVED", "OPENGAUSS_ENCODING_MISMATCH", "SELECT_OPENGAUSS_UTF8_DATABASE"));
        checks.add(observed("OPENGAUSS_LOGICAL_WAL", probe, source == null ? null : equal("logical", source.wal()),
                "OPENGAUSS_LOGICAL_WAL_OBSERVED", "OPENGAUSS_WAL_LEVEL_MISMATCH", "ENABLE_OPENGAUSS_LOGICAL_WAL"));
        checks.add(observed("OPENGAUSS_SUBSCRIPTION", probe, source == null ? null : equal("on", source.subscription()),
                "OPENGAUSS_SUBSCRIPTION_ENABLED", "OPENGAUSS_SUBSCRIPTION_DISABLED", "ENABLE_OPENGAUSS_SUBSCRIPTION"));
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
            case "MYSQL", "POLARDB", "MARIADB", "PERCONA_SERVER", "TIDB", "DORIS", "OCEANBASE", "STARROCKS" -> "SELECT 1 FROM information_schema.SCHEMATA LIMIT 1";
            case "POSTGRESQL", "OPENGAUSS", "GAUSSDB", "KINGBASE", "GBASE_8C", "GREENPLUM", "CLOUDBERRY" -> "SELECT 1 FROM pg_catalog.pg_namespace LIMIT 1";
            case "ORACLE" -> "SELECT 1 FROM SYS.ALL_USERS WHERE ROWNUM = 1";
            case "SQLSERVER" -> "SELECT TOP (1) 1 FROM sys.schemas";
            case "DM" -> "SELECT 1 FROM ALL_OBJECTS WHERE ROWNUM = 1";
            case "IBM_DB2" -> "SELECT 1 FROM SYSCAT.SCHEMATA FETCH FIRST 1 ROW ONLY";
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
            case "STARROCKS" -> "SELECT 1 FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = ? LIMIT 1";
            case "MYSQL", "POLARDB", "MARIADB", "PERCONA_SERVER", "TIDB", "DORIS", "OCEANBASE" -> "SELECT 1 FROM information_schema.SCHEMATA WHERE CAST(SCHEMA_NAME AS BINARY) = CAST(? AS BINARY) LIMIT 1";
            case "POSTGRESQL", "OPENGAUSS", "GAUSSDB", "KINGBASE", "GBASE_8C", "GREENPLUM", "CLOUDBERRY" -> """
                    SELECT pg_catalog.has_schema_privilege(oid, 'USAGE')
                    FROM pg_catalog.pg_namespace WHERE nspname = ? LIMIT 1
                    """;
            case "ORACLE" -> "SELECT 1 FROM SYS.ALL_USERS WHERE username = ? AND ROWNUM = 1";
            case "SQLSERVER" -> "SELECT TOP (1) 1 FROM sys.schemas WHERE name = ?";
            case "DM" -> "SELECT 1 FROM ALL_OBJECTS WHERE OWNER = ? AND ROWNUM = 1";
            case "IBM_DB2" -> "SELECT 1 FROM SYSCAT.SCHEMATA WHERE SCHEMANAME = ? FETCH FIRST 1 ROW ONLY";
            default -> throw new AssertionError(read.product);
        };
        if (List.of("POSTGRESQL", "OPENGAUSS", "GAUSSDB", "KINGBASE", "GBASE_8C", "GREENPLUM", "CLOUDBERRY").contains(read.product)) {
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
            if (mysqlCatalog(product) && expected == null) {
                return notChecked(DATABASE, "MYSQL_DEFAULT_DATABASE_NOT_SELECTED", "SELECT_DATABASE_IF_REQUIRED");
            }
            if (mysqlCatalog(product)) return check(DATABASE, false, "DATABASE_MATCHED", "DATABASE_MISMATCHED", CHECK_DATABASE);
            return unknown(DATABASE, "DATABASE_SCOPE_UNAVAILABLE", CHECK_DATABASE);
        }
        if (expected == null) return check(DATABASE, true, "CONNECTED_DATABASE_OBSERVED", "DATABASE_SCOPE_UNAVAILABLE", CHECK_DATABASE);
        return check(DATABASE, expected.equals(actual), "DATABASE_MATCHED", "DATABASE_MISMATCHED", CHECK_DATABASE);
    }

    private static boolean mysqlCatalog(String product) {
        var target = io.github.rivomesh.cdc.TargetProduct.valueOf(product);
        return target.mysqlDialect() || target == io.github.rivomesh.cdc.TargetProduct.DORIS
                || target == io.github.rivomesh.cdc.TargetProduct.STARROCKS;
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
