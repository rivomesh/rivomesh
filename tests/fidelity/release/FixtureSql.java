import java.sql.*;
class FixtureSql {
    public static void main(String[] a)throws Exception{
        Class.forName(a[2]);
        try(var db=DriverManager.getConnection(a[0],a[1],System.getenv("FD_DB_PASSWORD"));var q=db.createStatement()){
            for(String sql:new String(System.in.readAllBytes(),java.nio.charset.StandardCharsets.UTF_8).split(";")){
                if(!sql.isBlank()&&q.execute(sql))try(var rows=q.getResultSet()){
                    while(rows.next())System.out.println(rows.getString(1));
                }
            }
        }
    }
}
