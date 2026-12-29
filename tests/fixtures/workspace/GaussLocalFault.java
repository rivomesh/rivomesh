package io.github.rivomesh;

import java.sql.*;
import java.util.Properties;
import java.lang.reflect.InvocationTargetException;
import static io.github.rivomesh.GaussGridProbe.*;
import io.github.rivomesh.api.JdbcWorkspaceWriteProvider.State;

/** Only topology and catalog discovery are simulated. All DML, locking and transaction replies use GaussDB. */
public class GaussLocalFault {
    static Connection open(int port) throws SQLException {
        var props=new Properties();
        props.setProperty("user","grid_editor");
        props.setProperty("password",System.getenv("WS_LOCAL_PASSWORD"));
        return new io.github.rivomesh.gaussdb.jdbc.Driver().connect(
            "jdbc:postgresql://127.0.0.1:"+port+"/grid_b?sslmode=disable&socketTimeout=10",props);
    }
    static Connection model(Connection db) {
        var catalog=new GaussGridProbe().session();
        return proxy(Connection.class,(p,m,a)->{
            boolean simulated=m.getName().equals("createStatement") || m.getName().equals("getCatalog");
            if (m.getName().equals("prepareStatement")) {
                String sql=(String)a[0];
                simulated=sql.equals(GaussDbGridWriter.CATALOG)||sql.contains("pgxc_node")||sql.contains("version()");
            }
            try { return m.invoke(simulated?catalog:db,a); }
            catch (InvocationTargetException failure) { throw failure.getCause(); }
        });
    }
    public static void main(String[] args) throws Exception {
        int port=Integer.parseInt(args[0]), relay=Integer.parseInt(args[1]);
        var state=State.valueOf(args[2]);
        boolean conflict=Boolean.parseBoolean(args[3]);
        try(var db=open(port);var s=db.createStatement()) {
            if (state==State.COMMITTED) s.execute("CREATE SCHEMA business");
            s.execute("DROP TABLE IF EXISTS business.stock");
            s.execute("CREATE TABLE business.stock(id integer primary key,n integer)");
            s.execute("INSERT INTO business.stock VALUES (2,6),(3,1)");
            var id=GaussDbGridWriter.identify(model(db),TABLE,CN);
            if (conflict) s.execute("UPDATE business.stock SET n=8 WHERE id=2");
            var result=new GaussDbGridWriter(e->model(open(relay))).executeGrid(CN,TABLE,id,BATCH,()->{});
            if(result.state()!=state) throw new AssertionError(result);
            try(var rows=s.executeQuery("SELECT id,n FROM business.stock ORDER BY id")) {
                boolean applied=state!=State.ROLLED_BACK;
                check(rows.next() && rows.getInt(1)==(applied?1:2) && rows.getInt(2)==(applied?5:conflict?8:6));
                check(rows.next() && rows.getInt(1)==(applied?2:3) && rows.getInt(2)==(applied?7:1));
                check(!rows.next());
            }
            System.out.println("PASS independent rows "+state+" conflict="+conflict);
        }
    }
}
