import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashMap;

/** Compile alongside AdbFreeQualification with the RivoMesh app JAR on the classpath, then run this class. */
public final class AdbFreeQualificationTest {
    private static final String IMAGE = "ghcr.io/oracle/adb-free@sha256:" + "a".repeat(64);
    private static final String VERSION = "19.33.0.1.0";

    public static void main(String[] args) throws Exception {
        var options = AdbFreeQualification.Options.parse(new String[]{IMAGE, VERSION, "MYATP", "RIVO", "--fixture-write"});
        reject("PINNED_ADB_IMAGE_REQUIRED", () -> AdbFreeQualification.Options.parse(
                new String[]{"ghcr.io/oracle/adb-free:latest", VERSION, "MYATP", "RIVO"}));
        reject("EXPECTED_PDB_REQUIRED", () -> AdbFreeQualification.Options.parse(
                new String[]{IMAGE, VERSION, "CDB$ROOT", "RIVO"}));
        identity("tcps", "MYATP", "RIVO").verify(options, "RIVO");
        reject("SERVER_TCPS_REQUIRED", () -> identity("tcp", "MYATP", "RIVO").verify(options, "RIVO"));
        reject("PDB_MISMATCH", () -> identity("tcps", "OTHER", "RIVO").verify(options, "RIVO"));
        reject("LOGIN_IDENTITY_MISMATCH", () -> identity("tcps", "MYATP", "RIVO").verify(options, "OTHER"));
        reject("FIXTURE_SCHEMA_MUST_BE_OWNED_BY_LOGIN", () -> identity("tcps", "MYATP", "OTHER").verify(options, "RIVO"));
        transactionProbe(false);
        transactionProbe(true);
        System.out.println("PASS ADB preflight inputs, server identity, transaction probe and scoped cleanup");
    }

    private static AdbFreeQualification.Identity identity(String protocol, String pdb, String schema) {
        return new AdbFreeQualification.Identity(protocol, pdb, "RIVO", schema, VERSION, "AL32UTF8", "fixture", "myatp_low");
    }

    private static void reject(String expected, Runnable operation) {
        try {
            operation.run();
        } catch (AdbFreeQualification.ProbeFailure failure) {
            if (expected.equals(failure.getMessage())) return;
            throw failure;
        }
        throw new AssertionError(expected);
    }

    private static void transactionProbe(boolean failCommit) throws SQLException {
        String url = "jdbc:h2:mem:adb-qualification-" + failCommit + ";MODE=Oracle";
        try (var observer = DriverManager.getConnection(url, "sa", ""); var writer = DriverManager.getConnection(url, "sa", "");
             var setup = observer.createStatement()) {
            setup.executeUpdate("CREATE TABLE PUBLIC.KEEP (ID NUMBER(10) PRIMARY KEY)");
            var report = new HashMap<String, Object>();
            try {
                AdbFreeQualification.verifyTransactions(oracleDropSyntax(observer),
                        failCommit ? rejectCommit(writer) : writer, "PUBLIC", report);
                if (failCommit) throw new AssertionError("Expected injected commit failure");
            } catch (SQLException failure) {
                if (!failCommit || !"test commit failure".equals(failure.getMessage())) throw failure;
            }
            if (!"DROPPED".equals(report.get("fixtureCleanup"))) throw new AssertionError("Fixture cleanup missing");
            try (var remaining = setup.executeQuery("SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA='PUBLIC'")) {
                if (!remaining.next() || !"KEEP".equals(remaining.getString(1)) || remaining.next()) {
                    throw new AssertionError("Expected only the unrelated table to remain");
                }
            }
        }
    }

    private static Connection oracleDropSyntax(Connection connection) {
        return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                (proxy, method, arguments) -> {
                    Object result = invoke(connection, method, arguments);
                    if (!method.getName().equals("createStatement")) return result;
                    return Proxy.newProxyInstance(Statement.class.getClassLoader(), new Class<?>[]{Statement.class},
                            (statement, call, values) -> {
                                if (call.getName().equals("executeUpdate") && values[0] instanceof String sql
                                        && sql.startsWith("DROP TABLE ") && sql.endsWith(" PURGE")) {
                                    values[0] = sql.substring(0, sql.length() - " PURGE".length());
                                }
                                return invoke(result, call, values);
                            });
                });
    }

    private static Connection rejectCommit(Connection connection) {
        return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                (proxy, method, arguments) -> {
                    if (method.getName().equals("commit")) throw new SQLException("test commit failure");
                    return invoke(connection, method, arguments);
                });
    }

    private static Object invoke(Object target, Method method, Object[] arguments) throws Throwable {
        try {
            return method.invoke(target, arguments);
        } catch (InvocationTargetException failure) {
            throw failure.getCause();
        }
    }
}
