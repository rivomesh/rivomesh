package io.github.rivomesh;

import java.sql.*;
import java.util.*;

public class MysqlRowsProbe {
    private static void require(boolean condition) {
        if (!condition) throw new AssertionError();
    }

    public static void main(String[] args) throws Exception {
        var endpoint = "jdbc:mysql://127.0.0.1:"+Integer.parseInt(args[0])+"/grid?sslMode=DISABLED&allowPublicKeyRetrieval=true";
        var tuple = new LinkedHashMap<String,Long>();
        tuple.put("b",2L);
        tuple.put("a",1L);
        for (boolean changed : List.of(false,true)) {
            try (var db=DriverManager.getConnection(endpoint+"&useAffectedRows="+changed,"fixture",System.getenv("MYSQL_PASSWORD"));
                 var s=db.createStatement()) {
                s.execute("DROP TABLE IF EXISTS paired,alternate,nullable_key,unsafe,triggered,plain");
                s.execute("CREATE TABLE paired(a bigint,b bigint,n bigint DEFAULT 5, PRIMARY KEY(a,b)) ENGINE=InnoDB");
                s.execute("CREATE TABLE alternate(a bigint NOT NULL,b bigint NOT NULL,n bigint, UNIQUE(a,b)) ENGINE=InnoDB");
                s.execute("CREATE TABLE nullable_key(a bigint,b bigint,n bigint, UNIQUE(a,b)) ENGINE=InnoDB");
                s.execute("CREATE TABLE unsafe(a bigint,b bigint,n bigint, PRIMARY KEY(a,b)) ENGINE=MyISAM");
                s.execute("CREATE TABLE triggered LIKE paired");
                s.execute("CREATE TABLE plain(a bigint,b bigint,n bigint)");
                s.execute("CREATE TRIGGER mutate BEFORE UPDATE ON triggered FOR EACH ROW SET NEW.n=9");
                s.execute("INSERT INTO paired(a,b) VALUES (1,2),(1,3),(2,1)");
                s.execute("INSERT INTO alternate VALUES (1,2,NULL)");
                db.setAutoCommit(false);
                require(s.executeUpdate("UPDATE paired SET n=5 WHERE a=1 AND b=2")==(changed?0:1));
                for (var table:List.of("paired","alternate","nullable_key","unsafe","triggered","plain")) {
                    try {
                        var key=MysqlWorkspaceRows.key(db,table);
                        require(List.of("paired","alternate").contains(table));
                        require(key.equals(List.of("a","b")));
                    } catch (SQLFeatureNotSupportedException denied) {
                        require(!List.of("paired","alternate").contains(table));
                    }
                }
                try {
                    MysqlWorkspaceRows.update(db,"paired",Map.of("a",1L),"n",5L,7L);
                    throw new AssertionError("accepted partial key");
                } catch (SQLFeatureNotSupportedException expected) {}
                require(MysqlWorkspaceRows.update(db,"paired",tuple,"n",5L,5L)==MysqlWorkspaceRows.Result.UNCHANGED);
                require(MysqlWorkspaceRows.update(db,"paired",tuple,"n",5L,7L)==MysqlWorkspaceRows.Result.UPDATED);
                require(MysqlWorkspaceRows.update(db,"paired",tuple,"n",5L,9L)==MysqlWorkspaceRows.Result.CONFLICT);
                require(MysqlWorkspaceRows.update(db,"alternate",tuple,"n",null,3L)==MysqlWorkspaceRows.Result.UPDATED);
                try (var rs=s.executeQuery("SELECT SUM(n) FROM paired")) { require(rs.next() && rs.getLong(1)==17); }
                db.rollback();
                try (var rs=s.executeQuery("SELECT SUM(n) FROM paired")) { require(rs.next() && rs.getLong(1)==15); }
                db.rollback();
            }
        }
        System.out.println("PASS MySQL composite and unique keys, transaction engine, triggers, defaults, counts and rollback");
    }
}
