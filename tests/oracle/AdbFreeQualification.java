import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.OracleTcpsAddress;
import io.github.rivomesh.cdc.Codec;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Set RIVOMESH_ADB_URL, RIVOMESH_ADB_USER and RIVOMESH_ADB_PASSWORD in the environment.
 * Configure the issuing CA in the JVM truststore. Run in the same network and trust context as the executor.
 * java -cp 'rivomesh.jar:ojdbc11.jar' tests/oracle/AdbFreeQualification.java \
 *      IMAGE@SHA256 ENGINE_VERSION PDB CATALOG_OWNER [--fixture-write]
 * Enable writes only with a disposable application schema owned by the login account.
 */
public final class AdbFreeQualification {
    private static final int SAMPLE_LIMIT = 10;
    private static final int QUERY_TIMEOUT_SECONDS = 15;
    private static final Pattern IMAGE = Pattern.compile("ghcr\\.io/oracle/adb-free@sha256:[a-f0-9]{64}");
    private static final Pattern NAME = Pattern.compile("[A-Z][A-Z0-9_$#]{0,127}");
    private static final Pattern ENGINE_VERSION = Pattern.compile("[0-9]+(?:\\.[0-9]+){4}");

    record Options(String image, String engineVersion, String pdb, String catalogOwner, boolean write) {
        static Options parse(String[] args) {
            require(args.length == 4 || args.length == 5 && args[4].equals("--fixture-write"), "USAGE");
            require(IMAGE.matcher(args[0]).matches(), "PINNED_ADB_IMAGE_REQUIRED");
            require(ENGINE_VERSION.matcher(args[1]).matches(), "EXACT_ENGINE_VERSION_REQUIRED");
            require(NAME.matcher(args[2]).matches() && !args[2].equals("CDB$ROOT") && !args[2].equals("PDB$SEED"),
                    "EXPECTED_PDB_REQUIRED");
            require(NAME.matcher(args[3]).matches(), "CATALOG_OWNER_REQUIRED");
            return new Options(args[0], args[1], args[2], args[3], args.length == 5);
        }
    }

    record Identity(String protocol, String pdb, String user, String schema, String version, String charset,
                    String database, String service) {
        void verify(Options options, String expectedUser) {
            require("tcps".equalsIgnoreCase(protocol), "SERVER_TCPS_REQUIRED");
            require(options.pdb.equals(pdb), "PDB_MISMATCH");
            require(expectedUser.equals(user), "LOGIN_IDENTITY_MISMATCH");
            require(options.engineVersion.equals(version), "ENGINE_VERSION_MISMATCH");
            require(database != null && service != null, "SESSION_IDENTITY_UNAVAILABLE");
            if (options.write) {
                require("AL32UTF8".equals(charset), "DESTINATION_AL32UTF8_REQUIRED");
                require(user.equals(schema) && user.equals(options.catalogOwner), "FIXTURE_SCHEMA_MUST_BE_OWNED_BY_LOGIN");
            }
        }
    }

    public static void main(String[] args) {
        if (args.length == 1 && args[0].equals("--help")) {
            System.out.println("""
                    java -cp 'rivomesh.jar:ojdbc11.jar' tests/oracle/AdbFreeQualification.java \\
                      IMAGE@SHA256 ENGINE_VERSION PDB CATALOG_OWNER [--fixture-write]
                    Set RIVOMESH_ADB_URL, RIVOMESH_ADB_USER and RIVOMESH_ADB_PASSWORD in the environment.
                    Import the server issuing CA into the executor JVM's truststore.
                    --fixture-write requires a dedicated disposable schema owned by the login account.
                    The image digest is supplied by the operator. The probe verifies the database engine version.
                    """);
            return;
        }
        var report = new LinkedHashMap<String, Object>();
        report.put("observedAt", Instant.now().toString());
        report.put("status", "FAIL");
        String step = "arguments";
        try {
            Options options = Options.parse(args);
            String url = System.getenv("RIVOMESH_ADB_URL");
            String user = System.getenv("RIVOMESH_ADB_USER");
            String password = System.getenv("RIVOMESH_ADB_PASSWORD");
            require(OracleTcpsAddress.isValid(url), "STRICT_ORACLE_TCPS_ADDRESS_REQUIRED");
            require(user != null && NAME.matcher(user).matches(), "ORACLE_USER_REQUIRED");
            require(password != null && !password.isEmpty(), "ORACLE_PASSWORD_REQUIRED");
            report.put("declaredImage", options.image);
            step = "connection";
            try (var connection = connect(url, user, password)) {
                step = "identity";
                Identity identity = readIdentity(connection);
                identity.verify(options, user);
                report.put("protocol", "tcps");
                report.put("pdb", identity.pdb);
                report.put("engineVersion", identity.version);
                report.put("database", identity.database);
                report.put("service", identity.service);
                report.put("jdbcDriverVersion", connection.getMetaData().getDriverVersion());
                step = "catalog";
                int sampled = sampleCatalog(connection, options.catalogOwner);
                report.put("visibleTableSampleCount", Math.min(sampled, SAMPLE_LIMIT));
                report.put("visibleTableSampleTruncated", sampled > SAMPLE_LIMIT);
                if (options.write) {
                    step = "fixture-write";
                    try (var writer = connect(url, user, password)) {
                        Identity writerIdentity = readIdentity(writer);
                        writerIdentity.verify(options, user);
                        require(identity.database.equals(writerIdentity.database) && identity.service.equals(writerIdentity.service),
                                "WRITER_DATABASE_IDENTITY_MISMATCH");
                        verifyTransactions(connection, writer, options.catalogOwner, report);
                    }
                }
                report.put("transactionProbe", options.write ? "PASS" : "SKIPPED");
            }
            report.put("status", "PASS");
        } catch (ProbeFailure failure) {
            report.put("code", failure.getMessage());
        } catch (SQLException failure) {
            report.put("code", "ORACLE_SQL_FAILED");
            report.put("oracleError", failure.getErrorCode());
        } catch (RuntimeException failure) {
            report.put("code", "PROBE_INTERNAL_ERROR");
        }
        report.put("step", step);
        System.out.println(Codec.encode(report));
        if (!report.get("status").equals("PASS")) System.exit(1);
    }

    private static Connection connect(String url, String user, String password) throws SQLException {
        return JdbcConnections.open("oracle.jdbc.OracleDriver", url, user, password,
                Map.of("oracle.net.CONNECT_TIMEOUT", "10000", "oracle.jdbc.ReadTimeout", "20000"));
    }

    static Identity readIdentity(Connection connection) throws SQLException {
        try (var query = timed(connection); var row = query.executeQuery("""
                SELECT SYS_CONTEXT('USERENV','NETWORK_PROTOCOL'), SYS_CONTEXT('USERENV','CON_NAME'),
                       SYS_CONTEXT('USERENV','SESSION_USER'), SYS_CONTEXT('USERENV','CURRENT_SCHEMA'),
                       (SELECT VERSION_FULL FROM PRODUCT_COMPONENT_VERSION WHERE VERSION_FULL IS NOT NULL),
                       (SELECT VALUE FROM NLS_DATABASE_PARAMETERS WHERE PARAMETER='NLS_CHARACTERSET'),
                       SYS_CONTEXT('USERENV','DB_UNIQUE_NAME'), SYS_CONTEXT('USERENV','SERVICE_NAME')
                FROM DUAL
                """)) {
            require(row.next(), "SESSION_IDENTITY_UNAVAILABLE");
            return new Identity(row.getString(1), row.getString(2), row.getString(3),
                    row.getString(4), row.getString(5), row.getString(6), row.getString(7), row.getString(8));
        }
    }

    static int sampleCatalog(Connection connection, String owner) throws SQLException {
        try (var query = connection.prepareStatement("SELECT 1 FROM ALL_USERS WHERE USERNAME=?")) {
            query.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
            query.setString(1, owner);
            try (var rows = query.executeQuery()) {
                require(rows.next(), "CATALOG_OWNER_NOT_VISIBLE");
            }
        }
        try (var query = connection.prepareStatement(
                "SELECT TABLE_NAME FROM ALL_TABLES WHERE OWNER=? FETCH FIRST " + (SAMPLE_LIMIT + 1) + " ROWS ONLY")) {
            query.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
            query.setString(1, owner);
            try (var rows = query.executeQuery()) {
                int count = 0;
                while (rows.next()) count++;
                return count;
            }
        }
    }

    static void verifyTransactions(Connection observer, Connection writer, String owner, Map<String, Object> report)
            throws SQLException {
        require(NAME.matcher(owner).matches(), "FIXTURE_SCHEMA_MUST_BE_OWNED_BY_LOGIN");
        String table = "RIVO_ADB_" + UUID.randomUUID().toString().replace("-", "").substring(0, 16).toUpperCase(java.util.Locale.ROOT);
        String qualified = owner + "." + table;
        report.put("fixtureTable", qualified);
        try (var ddl = timed(observer)) {
            ddl.executeUpdate("CREATE TABLE " + qualified + " (ID NUMBER(10) PRIMARY KEY)");
            report.put("fixtureCleanup", "PENDING");
            try {
                writer.setAutoCommit(false);
                try (var write = timed(writer); var read = timed(observer)) {
                    require(write.executeUpdate("INSERT INTO " + qualified + " VALUES (1)") == 1, "FIXTURE_INSERT_FAILED");
                    writer.commit();
                    require(rowCount(read, qualified, 1) == 1, "FIXTURE_COMMIT_NOT_OBSERVED");
                    require(write.executeUpdate("INSERT INTO " + qualified + " VALUES (2)") == 1, "FIXTURE_INSERT_FAILED");
                    writer.rollback();
                    require(rowCount(read, qualified, 2) == 0, "FIXTURE_ROLLBACK_NOT_OBSERVED");
                } finally {
                    writer.rollback();
                }
            } finally {
                ddl.executeUpdate("DROP TABLE " + qualified + " PURGE");
                report.put("fixtureCleanup", "DROPPED");
            }
        }
    }

    private static int rowCount(Statement query, String table, int id) throws SQLException {
        try (var row = query.executeQuery("SELECT COUNT(*) FROM " + table + " WHERE ID=" + id)) {
            require(row.next(), "FIXTURE_READ_FAILED");
            return row.getInt(1);
        }
    }

    private static Statement timed(Connection connection) throws SQLException {
        var statement = connection.createStatement();
        try {
            statement.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
            return statement;
        } catch (SQLException failure) {
            statement.close();
            throw failure;
        }
    }

    private static void require(boolean condition, String code) {
        if (!condition) throw new ProbeFailure(code);
    }

    static final class ProbeFailure extends IllegalArgumentException {
        ProbeFailure(String code) {
            super(code);
        }
    }
}
