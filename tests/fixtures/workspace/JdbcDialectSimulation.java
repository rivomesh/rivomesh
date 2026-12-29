package io.github.rivomesh.platform;

import io.github.rivomesh.api.JdbcWorkspaceProvider;
import java.sql.DriverManager;
import java.sql.Types;
import java.util.List;
import io.github.rivomesh.api.WorkspaceExtension.*;
import io.github.rivomesh.sqlserver.SqlServerGridPlan;
import java.util.ServiceLoader;

/** Exercise the packaged SQL limiter and provider before handing SQL to a local compatibility engine. */
public final class JdbcDialectSimulation {
    private static void apply(java.sql.Connection db, Origin origin, Change change, int count) throws Exception {
        var plan = new SqlServerGridPlan().compile(origin, change);
        try (var st = db.prepareStatement(plan.template())) {
            int i = 1;
            for (var arg : plan.parameters()) {
                if (arg.ordinal() == 0) st.setLong(i++, Long.parseLong(arg.value()));
                else st.setString(i++, arg.value());
            }
            if (st.executeUpdate() != count) throw new AssertionError("SQL Server affected rows");
        }
    }

    private static void grid(java.sql.Connection db) throws Exception {
        var origin = new Origin("sample","business","grid",List.of(
                new Column(0,"id",Types.BIGINT,true,false),new Column(1,"note",Types.VARCHAR,false,true)),null);
        var key = new Value(0,"9");
        var blank = new Value(1,null);
        var note = new Value(1,"中文");
        try (var st = db.createStatement()) {
            st.execute("CREATE TABLE business.grid(id BIGINT PRIMARY KEY,note NVARCHAR(100))");
            db.setAutoCommit(false);
            apply(db,origin,new Change(Action.INSERT,List.of(),List.of(key,blank)),1);
            db.commit();
            var update = new Change(Action.UPDATE,List.of(key,blank),List.of(note));
            apply(db,origin,update,1);
            apply(db,origin,update,0);
            try (var rows = st.executeQuery("SELECT note FROM business.grid WHERE id=9")) {
                if (!rows.next() || !"中文".equals(rows.getString(1))) throw new AssertionError();
            }
            db.rollback();
            apply(db,origin,new Change(Action.DELETE,List.of(key,blank),List.of()),1);
            db.commit();
            try (var rows = st.executeQuery("SELECT count(*) FROM business.grid")) {
                if (!rows.next() || rows.getInt(1)!=0) throw new AssertionError();
            }
            System.out.println("PASS SQLSERVER simulated bound grid, stale NULL refusal, rollback and readback");
        }
    }

    public static void main(String[] args) throws Exception {
        for (String product : new String[]{"ORACLE","IBM_DB2","SAP_HANA","SQLSERVER"}) {
            var provider = ServiceLoader.load(JdbcWorkspaceProvider.class).stream()
                    .map(ServiceLoader.Provider::get).filter(p -> p.product().equals(product)).findFirst().orElseThrow();
            String mode = switch(product) {
                case "ORACLE" -> "Oracle";
                case "IBM_DB2" -> "DB2";
                case "SQLSERVER" -> "MSSQLServer;DATABASE_TO_LOWER=TRUE";
                default -> "REGULAR";
            };
            try (var db = DriverManager.getConnection("jdbc:h2:mem:ws_"+product+";MODE="+mode);
                 var statement = db.createStatement()) {
                for (String schema : new String[]{"BUSINESS","OTHER"}) {
                    statement.execute("CREATE SCHEMA "+schema);
                    statement.execute("CREATE TABLE "+schema+".orders(id INT PRIMARY KEY, amount DECIMAL(20,2))");
                    statement.execute("INSERT INTO "+schema+".orders VALUES (1,"+
                            (schema.equals("BUSINESS")?"9007199254740993.23":"-1")+")");
                    statement.execute("INSERT INTO "+schema+".orders VALUES (2, NULL)");
                }
                db.setSchema(product.equals("SQLSERVER") ? "other" : "OTHER");
                String select=provider.prepareSql("SELECT amount FROM BUSINESS.orders WHERE id >= ? ORDER BY id");
                var prepared=WorkspaceSelectLimit.prepare(select,product,1);
                if (!Integer.valueOf(1).equals(prepared.automaticLimit())) throw new AssertionError(product);
                try (var query=db.prepareStatement(prepared.sql())) {
                    for (int id=1;id<=2;id++) {
                        query.setInt(1,id);
                        try (var rows=query.executeQuery()) {
                            if (!rows.next() || !java.util.Objects.equals(rows.getString(1),
                                    id==1?"9007199254740993.23":null) || rows.next()) throw new AssertionError(product);
                        }
                    }
                }
                if (product.equals("SQLSERVER")) grid(db);
                System.out.println("SIMULATED "+product+" "+provider.getClass().getSimpleName()+" "+prepared.sql());
            }
        }
    }
}
