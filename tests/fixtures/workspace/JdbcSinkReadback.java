import java.sql.*;

class JdbcSinkReadback {
    public static void main(String[] args) throws Exception {
        Class.forName(args[2]);
        try(var db=DriverManager.getConnection(args[0],args[1],System.getenv("OUTBOX_PASSWORD"));
            var stmt=db.createStatement()) {

            if(args.length==3 && args[0].startsWith("jdbc:db2:")) {
                try(var rs=stmt.executeQuery("SELECT service_level FROM sysibmadm.env_inst_info")) {
                    rs.next();
                    String level=rs.getString(1).trim();
                    if(!level.equals("DB2 v11.5.9.0")) throw new IllegalArgumentException("Unexpected Db2 version");
                    System.out.println(level);
                }
                return;
            }
            if(args.length==3 && args[2].contains("gaussdb")) {
                try(var rs=stmt.executeQuery("select version()")) {
                    rs.next();
                    System.out.println(rs.getString(1).split("\n")[0]);
                }
                return;
            }
            if(args.length==3) { System.out.println(db.getMetaData().getDatabaseProductVersion()); return; }
            String schema=args.length==5?args[4]:"recovery";
            if(!schema.matches("recovery|rm[0-9a-f]{12}")) throw new IllegalArgumentException();
            try(var rows=stmt.executeQuery("SELECT * FROM \""+schema+"\".\"orders\" ORDER BY 1")){
                while(rows.next()) System.out.println(rows.getString(1)+"|"+rows.getString(2));
            }
        }
    }
}
