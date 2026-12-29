import java.sql.DriverManager;
import java.nio.charset.StandardCharsets;

/** Execute fixture statements against an isolated loopback service. */
class OutboxSql {
    public static void main(String[] args) throws Exception {
        Class.forName(args[2]);
        String password = System.getenv("OUTBOX_PASSWORD");
        try (var db = DriverManager.getConnection(args[0], args[1], args.length == 4 ? "" : password);
             var stmt = db.createStatement()) {
            if (args.length == 4) {
                if (!password.matches("[A-Za-z0-9@]+")) throw new IllegalArgumentException();
                stmt.execute("ALTER USER 'root'@'%' IDENTIFIED BY '"+password+"'");
            }
            if (args[0].startsWith("jdbc:db2:")) {
                try (var rows = stmt.executeQuery("SELECT service_level FROM sysibmadm.env_inst_info")) {
                    rows.next();
                    System.out.println(rows.getString(1).trim());
                }
            } else if (args[0].startsWith("jdbc:dm:")) {
                try (var rows = stmt.executeQuery("SELECT SYS_CONTEXT('USERENV','DB_NAME') FROM DUAL")) {
                    rows.next();
                    System.out.println(db.getMetaData().getDatabaseProductVersion()+" "+rows.getString(1));
                }
            } else if (args[0].startsWith("jdbc:gbasedbt-sqli:")) {
                System.out.println(db.getMetaData().getDatabaseProductVersion());
            } else if (args[0].startsWith("jdbc:oscar:") || args[0].startsWith("jdbc:sap:")) {
                System.out.println(db.getMetaData().getDatabaseProductVersion().split("\n")[0]);
            } else try (var rows = stmt.executeQuery("SELECT version()")) {
                rows.next();
                System.out.println(rows.getString(1).split("\n")[0]);
            }
            String input = new String(System.in.readAllBytes(),StandardCharsets.UTF_8);
            if (args.length == 5 && args[4].equals("single")) {
                stmt.execute(input);
                return;
            }
            for (String sql : input.split(";")) {
                if (sql.isBlank()) continue;
                switch (sql.trim()) {
                    case "BEGIN" -> db.setAutoCommit(false);
                    case "COMMIT" -> db.commit();
                    case "ROLLBACK" -> db.rollback();
                    default -> stmt.execute(sql.trim());
                }
            }
        }
    }
}
