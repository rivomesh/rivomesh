import java.nio.charset.StandardCharsets;
import java.sql.DriverManager;
import java.sql.SQLException;

/** Executes only disposable DM fixture operations and reports their native outcome. */
public class DmExistingBaselineFixture {
    public static void main(String[] args) throws Exception {
        String input = new String(System.in.readAllBytes(), StandardCharsets.UTF_8);
        Class.forName("dm.jdbc.driver.DmDriver");
        try (var db = DriverManager.getConnection(System.getenv("DM_BASELINE_URL"), args[0],
                System.getenv("DM_BASELINE_PASSWORD")); var query = db.createStatement()) {
            if (input.isBlank() && args.length > 1) {
                try (var schemas = db.getMetaData().getSchemas()) {
                    while (schemas.next())
                        if (args[1].equals(schemas.getString("TABLE_SCHEM"))) System.out.println("RM:SCHEMA");
                }
                try (var tables = db.getMetaData().getTables(null, args[1], "rm_sink_job", new String[]{"TABLE"})) {
                    while (tables.next())
                        if (args[1].equals(tables.getString("TABLE_SCHEM"))) System.out.println("RM:JOB");
                }
            }
            query.setQueryTimeout(15);
            int position = 0;
            for (String sql : input.split(";\\s*(?:\\r?\\n|$)")) {
                if (sql.isBlank()) continue;
                position++;
                try {
                    if (!query.execute(sql.strip())) continue;
                    try (var rows = query.getResultSet()) {
                        while (rows.next()) System.out.println(rows.getString(1));
                    }
                } catch (SQLException failure) {
                    boolean privilege = failure.getErrorCode() == -5512 || failure.getErrorCode() == -5504;
                    if (privilege) System.err.println("Fixture account lacks access for statement " + position);
                    System.err.println("DM fixture statement " + position + " SQLSTATE=" + failure.getSQLState()
                            + " vendor=" + failure.getErrorCode());
                    System.exit(1);
                }
            }
        }
    }
}
