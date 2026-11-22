import java.sql.*;

/** Reads committed native values without using the Rivomesh sink or its decoder. */
class ReadRows {
    public static void main(String[] args) throws Exception {
        Class.forName("com.gbasedbt.jdbc.Driver");
        try (Connection connection = DriverManager.getConnection(args[0], "gbasedbt", System.getenv("USERPASS"));
             Statement statement = connection.createStatement()) {
            statement.execute("SET LOCK MODE TO WAIT 5");
            statement.execute("SET ISOLATION TO COMMITTED READ LAST COMMITTED");
            for (int query = 1; query < args.length; query++) {
                if (!statement.execute(args[query])) continue;
                try (ResultSet rows = statement.getResultSet()) {
                    int fields = rows.getMetaData().getColumnCount();
                    while (rows.next()) {
                        for (int field = 1; field <= fields; field++) {
                            if (field > 1) System.out.print("|");
                            String value = rows.getString(field);
                            System.out.print(value == null ? "<NULL>" : value);
                        }
                        System.out.println();
                    }
                }
            }
        }
    }
}
