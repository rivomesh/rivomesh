import java.sql.*;
import java.util.Properties;

/** Isolated MariaDB 11.4 only. This verifies driver semantics, not grid admission. */
public class MariaDbSemantics {
    static void require(boolean value) {
        if (!value) throw new AssertionError();
    }

    static Connection open(int port, boolean affected) throws SQLException {
        var props = new Properties();
        props.setProperty("user","fixture");
        props.setProperty("password",System.getenv("MARIADB_PASSWORD"));
        props.setProperty("useAffectedRows",Boolean.toString(affected));
        props.setProperty("connectTimeout","3000");
        props.setProperty("socketTimeout","10000");
        return DriverManager.getConnection("jdbc:mysql://127.0.0.1:"+port+"/grid",props);
    }

    public static void main(String[] args) throws Exception {
        int port = Integer.parseInt(args[0]);
        try (var db=open(port,false); var st=db.createStatement()) {
            try (var rows=st.executeQuery("SELECT VERSION()")) {
                require(rows.next() && rows.getString(1).startsWith("11.4.") && rows.getString(1).contains("MariaDB"));
                System.out.println(rows.getString(1)+" "+db.getMetaData().getDriverVersion());
            }
            st.execute("CREATE TABLE `grid`.`order` (`id` BIGINT AUTO_INCREMENT PRIMARY KEY, "+
                       "`note` VARCHAR(60), `size` INT AS (CHAR_LENGTH(`note`)) STORED) ENGINE=InnoDB");
            require(st.executeUpdate("INSERT INTO `order`(note) VALUES ('one')", Statement.RETURN_GENERATED_KEYS)==1);
            try (var keys=st.getGeneratedKeys()) { require(keys.next() && keys.getLong(1)==1 && !keys.next()); }
            try (var rows=st.executeQuery("SELECT engine FROM information_schema.tables WHERE table_schema='grid' AND table_name='order'")) {
                require(rows.next() && "InnoDB".equals(rows.getString(1)));
            }
            try (var rows=st.executeQuery("SELECT column_key,extra FROM information_schema.columns WHERE table_schema='grid' AND table_name='order' ORDER BY ordinal_position")) {
                require(rows.next() && "PRI".equals(rows.getString(1)) && rows.getString(2).contains("auto_increment"));
                require(rows.next() && rows.next() && rows.getString(2).contains("GENERATED"));
            }
            String same="UPDATE `order` SET note='one' WHERE id=1";
            require(st.executeUpdate(same)==1);
            try (var other=open(port,true); var changed=other.createStatement()) {
                require(changed.executeUpdate(same)==0);
                require(changed.executeUpdate("UPDATE `order` SET note='two' WHERE id=1")==1);
            }
            db.setAutoCommit(false);
            try {
                require(st.executeUpdate("UPDATE `order` SET note='stale' WHERE id=1 AND BINARY note=BINARY 'one'")==0);
                require(st.executeUpdate("DELETE FROM `order` WHERE id=1")==1);
                require(st.executeUpdate("INSERT INTO `order`(note) VALUES ('new')")==1);
            } finally { db.rollback(); }
        }
        try (var db=open(port,false); var st=db.createStatement(); var rows=st.executeQuery("SELECT id,note,`size` FROM `order`")) {
            require(rows.next() && rows.getLong(1)==1 && "two".equals(rows.getString(2)) && rows.getInt(3)==3 && !rows.next());
        }
        System.out.println("PASS MariaDB identifiers, generated keys, counts, conflict and rollback");
    }
}
