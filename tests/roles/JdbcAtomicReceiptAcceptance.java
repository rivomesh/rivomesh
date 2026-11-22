import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

/** Checks a native target's transaction contract before implementing its Rivomesh writer. */
public final class JdbcAtomicReceiptAcceptance {
    private static final String ROWS = "rm3_probe_rows";
    private static final String RECEIPTS = "rm3_probe_receipts";
    private static final int TIMEOUT_SECONDS = 10;

    public static void main(String[] args) throws SQLException, ClassNotFoundException {
        if (args.length != 0) throw new IllegalArgumentException("Use the RIVOMESH_TEST_JDBC environment settings");
        String driver = System.getenv("RIVOMESH_TEST_JDBC_DRIVER");
        if (driver != null && !driver.isBlank()) Class.forName(driver);
        boolean gbase8s = "com.gbasedbt.jdbc.Driver".equals(driver) || "com.gbasedbt.jdbc.IfxDriver".equals(driver);
        String url = required("RIVOMESH_TEST_JDBC_URL");
        String username = required("RIVOMESH_TEST_JDBC_USER");
        String password = required("RIVOMESH_TEST_JDBC_PASSWORD");
        String baseline = UUID.randomUUID().toString();
        try (Connection writer = DriverManager.getConnection(url, username, password);
             Connection observer = DriverManager.getConnection(url, username, password)) {
            if (gbase8s) {
                if (!observer.getMetaData().getDatabaseProductName().toLowerCase(java.util.Locale.ROOT).contains("gbase"))
                    throw new IllegalStateException("GBase 8s requires the native product");
                try (Statement isolation = observer.createStatement()) {
                    isolation.setQueryTimeout(TIMEOUT_SECONDS);
                    isolation.execute("SET ISOLATION TO COMMITTED READ LAST COMMITTED");
                }
            }
            writer.setAutoCommit(false);
            expect(observer, Map.of(), "empty disposable tables");
            try {
                insert(writer, ROWS, 1, baseline);
                insert(writer, RECEIPTS, 1, baseline);
                expect(observer, Map.of(), "isolation before commit");
                writer.commit();
                expect(observer, Map.of(1, baseline), "joint commit");

                insert(writer, ROWS, 2, baseline);
                insert(writer, RECEIPTS, 2, baseline);
                writer.rollback();
                expect(observer, Map.of(1, baseline), "joint rollback");

                insert(writer, ROWS, 3, baseline);
                try {
                    insert(writer, RECEIPTS, 1, baseline);
                    throw new IllegalStateException("Native receipt primary key accepted a duplicate");
                } catch (SQLException rejected) {
                    String state = rejected.getSQLState();
                    boolean gbaseDuplicate = gbase8s && (rejected.getErrorCode() == -239 || rejected.getErrorCode() == -268);
                    if (!gbaseDuplicate && (state == null || !state.startsWith("23"))) throw rejected;
                }
                writer.rollback();
                expect(observer, Map.of(1, baseline), "rollback after duplicate native receipt");
                try (Connection reopened = DriverManager.getConnection(url, username, password)) {
                    expect(reopened, Map.of(1, baseline), "fresh connection visibility");
                }
            } finally {
                writer.rollback();
                deleteProbeRows(writer, ROWS, baseline);
                deleteProbeRows(writer, RECEIPTS, baseline);
                writer.commit();
            }
        }
        System.out.println("NATIVE_TRANSACTION_CONTRACT_ACCEPTED");
    }

    private static String required(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) throw new IllegalArgumentException("Missing " + name);
        return value;
    }

    private static void insert(Connection connection, String table, int id, String value) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "INSERT INTO " + table + " (id, probe_token) VALUES (?, ?)")) {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            statement.setInt(1, id);
            statement.setString(2, value);
            if (statement.executeUpdate() != 1) throw new IllegalStateException("Unexpected native insert row count");
        }
    }

    private static void expect(Connection observer, Map<Integer, String> expected, String phase) throws SQLException {
        if (!expected.equals(read(observer, ROWS)) || !expected.equals(read(observer, RECEIPTS))) {
            throw new IllegalStateException("Native business and receipt rows do not match at " + phase);
        }
        System.out.println("PASS " + phase);
    }

    private static Map<Integer, String> read(Connection connection, String table) throws SQLException {
        Map<Integer, String> values = new TreeMap<>();
        try (PreparedStatement query = connection.prepareStatement("SELECT id, probe_token FROM " + table)) {
            query.setQueryTimeout(TIMEOUT_SECONDS);
            query.setMaxRows(4);
            try (ResultSet rows = query.executeQuery()) {
                while (rows.next()) {
                    if (values.put(rows.getInt(1), rows.getString(2)) != null)
                        throw new IllegalStateException("Native probe observed a duplicate row identity");
                }
            }
        }
        return values;
    }

    private static void deleteProbeRows(Connection connection, String table, String token) throws SQLException {
        try (PreparedStatement cleanup = connection.prepareStatement("DELETE FROM " + table + " WHERE probe_token = ?")) {
            cleanup.setQueryTimeout(TIMEOUT_SECONDS);
            cleanup.setString(1, token);
            cleanup.executeUpdate();
        }
    }
}
