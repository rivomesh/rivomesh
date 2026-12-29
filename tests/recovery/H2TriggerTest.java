import io.github.rivomesh.h2.capture.H2Capture;
import java.sql.*;
import java.util.concurrent.*;

public class H2TriggerTest {
    static void check(Statement s, String query, String expected) throws SQLException {
        try (var rs = s.executeQuery(query)) {
            if (!rs.next() || !expected.equals(rs.getString(1)) || rs.next()) throw new AssertionError(query);
        }
    }
    public static void main(String[] args) throws Exception {
        String url = "jdbc:h2:file:" + args[0] + ";LOCK_TIMEOUT=5000";
        try (var a = DriverManager.getConnection(url); var b = DriverManager.getConnection(url);
             var s = a.createStatement(); var t = b.createStatement();
             var pool = Executors.newSingleThreadExecutor()) {
            s.execute("CREATE TABLE orders(id BIGINT PRIMARY KEY,n VARCHAR(64))");
            H2Capture.install(a, "ORDERS");
            try {
                H2Capture.install(a,"ORDERS");
                throw new AssertionError("duplicate registration");
            } catch(SQLException e) {
                if (!e.getMessage().contains("already registered")) throw e;
            }
            a.setAutoCommit(false);
            s.execute("INSERT INTO orders VALUES (1,'one')");
            var save = a.setSavepoint();
            s.execute("UPDATE orders SET n='discard'");
            a.rollback(save);
            check(t, "SELECT last_seq FROM rm_cdc_head", "0");
            var second = pool.submit(() -> t.executeUpdate("INSERT INTO orders VALUES (2,NULL)"));
            try {
                second.get(200, TimeUnit.MILLISECONDS);
                throw new AssertionError("writer bypassed head");
            } catch(TimeoutException expected) {}
            s.execute("UPDATE orders SET n='new' WHERE id=1");
            a.commit();
            if (second.get(5, TimeUnit.SECONDS) != 1) throw new AssertionError();
            s.execute("DELETE FROM orders");
            a.rollback();
            check(t, "SELECT last_seq FROM rm_cdc_head", "2");
        }
        try (var c = DriverManager.getConnection(url); var s = c.createStatement()) {
            s.execute("DELETE FROM orders WHERE id=2");
            check(s, "SELECT last_seq FROM rm_cdc_head", "3");
            check(s, "SELECT LISTAGG(_rm_seq||_rm_side||_rm_count||COALESCE(n,'-'),',') WITHIN GROUP "
                + "(ORDER BY _rm_seq,_rm_ordinal,_rm_side) FROM \"rm_cdc_ORDERS\"",
                "1I2one,1U02one,1U12new,2I1-,3D1-");
        }
        System.out.println("PASS H2 registration, savepoint, concurrent commit ordering, rollback, reopen and images");
    }
}
