import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.math.BigDecimal;
import java.util.Set;

/** Only in-memory H2 or freshly created loopback fixtures. */
public final class JdbcConflictProbe {
    private static Connection open(String[] args) throws SQLException {
        if (args.length==0) return DriverManager.getConnection("jdbc:h2:mem:grid");
        if (args[0].equals("SIMULATE")) {
            String mode=switch(args[1]) {
                case "ORACLE" -> "Oracle";
                case "IBM_DB2" -> "DB2";
                case "SAP_HANA" -> "REGULAR";
                default -> throw new IllegalArgumentException();
            };
            return DriverManager.getConnection("jdbc:h2:mem:compat;MODE="+mode);
        }
        if (args[0].equals("GBASE_8S") || args[0].equals("DM")) {
            boolean dm=args[0].equals("DM");
            if (!args[1].startsWith(dm?"jdbc:dm://127.0.0.1:":"jdbc:gbasedbt-sqli://127.0.0.1:"))
                throw new IllegalArgumentException("Expected disposable loopback");
            return io.github.rivomesh.JdbcConnections.open(dm?"dm.jdbc.driver.DmDriver":"com.gbasedbt.jdbc.Driver",
                    args[1],args[2],System.getenv("OUTBOX_PASSWORD"));
        }
        int port=Integer.parseInt(args[1]);
        String secret=System.getenv("FIXTURE_PASSWORD");
        return switch (args[0]) {
            case "GREENPLUM", "CLOUDBERRY" -> DriverManager.getConnection(
                    "jdbc:postgresql://127.0.0.1:"+port+"/postgres","gpadmin",secret);
            case "OSCAR" -> DriverManager.getConnection(
                    "jdbc:oscar://127.0.0.1:"+port+"/OSRDB","SYSDBA",secret);
            case "KINGBASE" -> io.github.rivomesh.JdbcConnections.open("com.kingbase8.Driver",
                    "jdbc:kingbase8://127.0.0.1:"+port+"/test","system",secret);
            case "GBASE_8C" -> io.github.rivomesh.JdbcConnections.open("com.gbase8c.Driver",
                    "jdbc:gbase8c://127.0.0.1:"+port+"/postgres","rivomesh_writer",secret);
            default -> throw new IllegalArgumentException();
        };
    }

    public static void main(String[] args) throws SQLException {
        if(args.length>0 && args[0].equals("OSCAR")){
            try{Class.forName("com.oscar.Driver");}catch(ClassNotFoundException error){throw new SQLException(error);}
        }
        try (var editor = open(args);
             var concurrent = open(args);
             var setup = editor.createStatement()) {
            String product=args.length==0?"H2_DATABASE":args[0].equals("SIMULATE")?args[1]:args[0];
            boolean sqli=product.equals("GBASE_8S");
            String table=sqli?"rm_conflict":"conflict_test.\"order\"";
            if (!sqli) setup.execute(product.equals("DM") ? "CREATE SCHEMA conflict_test AUTHORIZATION SYSDBA"
                    : "CREATE SCHEMA conflict_test");
            setup.execute("CREATE TABLE "+table+" (id bigint primary key, n decimal(20,2), note varchar(80))" +
                    (Set.of("GREENPLUM","CLOUDBERRY").contains(product) ? " DISTRIBUTED BY (id)" : ""));
            setup.execute("INSERT INTO "+table+" VALUES (1, 1, NULL)");
            setup.execute("INSERT INTO "+table+" VALUES (2, 2, '原值')");
            editor.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            editor.setAutoCommit(false);
            String pagination=Set.of("H2_DATABASE","IBM_DB2","ORACLE").contains(product) ? "OFFSET ? ROWS FETCH NEXT ? ROWS ONLY" : "LIMIT ? OFFSET ?";
            try (var page = editor.prepareStatement(sqli ? "SELECT SKIP ? FIRST ? id,n,note FROM "+table+" ORDER BY id"
                    : "SELECT id,n,note FROM "+table+" ORDER BY id "+pagination);
                 var update = editor.prepareStatement("UPDATE "+table+" SET n=? WHERE id=? AND n=? AND (note=? OR (note IS NULL AND CAST(? AS VARCHAR(80)) IS NULL))")) {
                page.setInt(1,1);
                page.setInt(2,1);
                try (var rows = page.executeQuery()) {
                    check(rows.next() && rows.getLong(1)==2 && rows.getString(3).equals("原值") && !rows.next());
                }
                try (var other = concurrent.createStatement()) {
                    check(other.executeUpdate("UPDATE "+table+" SET note='并发' WHERE id=2")==1);
                }
                update.setBigDecimal(1,new BigDecimal("9007199254740993.23"));
                update.setLong(2,1);
                update.setBigDecimal(3,BigDecimal.ONE);
                update.setNull(4,java.sql.Types.VARCHAR);
                update.setNull(5,java.sql.Types.VARCHAR);
                check(update.executeUpdate()==1);
                update.setLong(2,2);
                update.setBigDecimal(3,BigDecimal.valueOf(2));
                update.setString(4,"原值");
                update.setString(5,"原值");
                check(update.executeUpdate()==0);
                editor.rollback();
                try (var rows = setup.executeQuery("SELECT n,note FROM "+table+" ORDER BY id")) {
                    check(rows.next() && rows.getBigDecimal(1).compareTo(new BigDecimal("1.00"))==0 && rows.getString(2)==null);
                    check(rows.next() && rows.getString(2).equals("并发") && !rows.next());
                }
                editor.rollback();
                System.out.println((args.length>0 && args[0].equals("SIMULATE") ? "SIMULATED "+product+" on " : "PASS ") + editor.getMetaData().getDatabaseProductName() + " pagination and conflict rollback");
            }
        }
    }

    private static void check(boolean ok) {
        if (!ok) throw new AssertionError();
    }
}
