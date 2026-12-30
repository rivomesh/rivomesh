package io.github.rivomesh;

import com.fasterxml.jackson.databind.node.IntNode;
import io.github.rivomesh.api.JdbcWorkspaceWriteProvider;
import io.github.rivomesh.api.JdbcWorkspaceWriteProvider.*;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider.Endpoint;
import io.github.rivomesh.api.WorkspaceExtension;
import io.github.rivomesh.api.WorkspaceExtension.*;
import io.github.rivomesh.api.JdbcWorkspaceWriteProvider.Change;
import java.io.IOException;
import java.lang.reflect.*;
import java.sql.*;
import java.util.*;

/** No network connections. Simulate CN responses at the JDBC boundary. */
public final class GaussGridProbe {
    interface Metadata extends ResultSetMetaData, io.github.rivomesh.gaussdb.jdbc.PGResultSetMetaData {}
    static final Endpoint CN=new Endpoint("invalid",1,"demo","tester","","","verify-full","offline");
    static final Table TABLE=new Table("business","stock","id",JdbcWorkspaceWriteProvider.Type.INTEGER,
            Map.of("n",JdbcWorkspaceWriteProvider.Type.INTEGER),true);
    static final List<Change> BATCH=List.of(
            new Change(Operation.INSERT,IntNode.valueOf(1),Map.of("n",IntNode.valueOf(5)),Map.of()),
            new Change(Operation.UPDATE,IntNode.valueOf(2),Map.of("n",IntNode.valueOf(7)),Map.of("n",IntNode.valueOf(6))),
            new Change(Operation.DELETE,IntNode.valueOf(3),Map.of(),Map.of("n",IntNode.valueOf(1))));
    int mutations,commits,rollbacks,checks;
    boolean conflict,disconnect,changed,revoke,coerced,insertOnly,selectOnly;
    boolean central;
    int reads;
    String fieldOid="23";
    static void check(boolean ok) { if (!ok) throw new AssertionError(); }

    @SuppressWarnings("unchecked")
    static <T> T proxy(Class<T> type,InvocationHandler handler) {
        return (T)Proxy.newProxyInstance(type.getClassLoader(),new Class<?>[]{type},handler);
    }

    ResultSet rows(String sql) {
        String[][] data;
        if (sql.contains("FROM ONLY")) {
            if (fieldOid.equals("3802")) {
                check(sql.contains("?::pg_catalog.jsonb::pg_catalog.text"));
                data=new String[][]{{"1",coerced?"[]":"[1, 2]","[1, 2]"}};
            } else if (fieldOid.equals("1009")) {
                check(sql.contains("?::pg_catalog.text[]::pg_catalog.text"));
                data=new String[][]{{"1",coerced?"{}":"{one,two}","{one,two}"}};
            } else if (fieldOid.equals("3969")) {
                data=new String[][]{{"1",coerced?"截断":"修改人"}};
            } else data=switch (++reads) {
                case 1 -> new String[][]{{"1",coerced?"0":"5"}};
                case 2 -> new String[][]{{"2","7"}};
                case 3 -> new String[0][];
                default -> throw new AssertionError();
            };
        } else if (sql.equals(GaussDbGridWriter.CATALOG)) {
            checks++;
            data=new String[2][22];
            for(int i=0;i<2;i++){
                Arrays.fill(data[i],"1");
                data[i][3]=i==0?"id":"n";
                data[i][4]=i==0?"23":fieldOid;
                data[i][5]="id";
                if (central) data[i][13]=null;
                data[i][15]=changed && checks>=3?"8 9":"1 2";
                data[i][17]="demo";
                data[i][18]="tester";
                data[i][21]=Boolean.toString(insertOnly && i==1);
            }
        } else if (sql.contains("a.attnum = k.indkey[0]")) data=new String[][]{{"id","23","true",Boolean.toString(!selectOnly)},{"n",fieldOid,"false",Boolean.toString(!selectOnly)}};
        else if (sql.contains("pg_settings")) data=new String[][]{{"true"}};
        else if (sql.contains("pgxc_node")) data=central?new String[][]{{"0","0","0"}}:new String[][]{{"3","3","1"}};
        else if (sql.contains("version()")) data=new String[][]{{"gaussdb (GaussDB Kernel 505.2.1.SPC0800 build test)"}};
        else throw new AssertionError(sql);
        int[] pos={-1};
        return proxy(ResultSet.class,(p,m,a)->switch(m.getName()){
            case "next" -> ++pos[0]<data.length;
            case "getString" -> data[pos[0]][(int)a[0]-1];
            case "getInt" -> Integer.parseInt(data[pos[0]][(int)a[0]-1]);
            case "getBoolean" -> Boolean.parseBoolean(data[pos[0]][(int)a[0]-1]);
            case "getLong" -> Long.parseLong(data[pos[0]][(int)a[0]-1]);
            case "close" -> null;
            default -> throw new AssertionError(m);
        });
    }

    Connection session() {
        return proxy(Connection.class,(p,m,a)->switch(m.getName()){
            case "createStatement","prepareStatement" -> proxy(PreparedStatement.class,(q,n,b)->switch(n.getName()){
                case "executeQuery" -> rows((String)(b==null?a[0]:b[0]));
                case "executeUpdate" -> ++mutations==2 && conflict?0:1;
                case "execute" -> false;
                case "setQueryTimeout","setInt","setString","close" -> null;
                default -> throw new AssertionError(n);
            });
            case "commit" -> {
                commits++;
                if(disconnect)throw new SQLException("lost acknowledgement","08006");
                yield null;
            }
            case "rollback" -> {rollbacks++;yield null;}
            case "getCatalog" -> "demo";
            case "setAutoCommit","close" -> null;
            default -> throw new AssertionError(m);
        });
    }
    void run(State expected,int count) throws Exception {
        var id=GaussDbGridWriter.identify(session(),TABLE,CN);
        var writer=new GaussDbGridWriter(e->session());
        var receipt=writer.executeGrid(CN,TABLE,id,BATCH,()->{if(revoke)throw new IOException();});
        check(receipt.state()==expected && mutations==count);
        check(commits==(expected==State.ROLLED_BACK?0:1) && rollbacks==1-commits);
    }
    void typedRoundTrip(String oid,boolean mismatch) throws Exception {
        fieldOid=oid;
        coerced=mismatch;
        var table=new Table("business","stock","id",JdbcWorkspaceWriteProvider.Type.INTEGER,
                Map.of("n",JdbcWorkspaceWriteProvider.Type.TEXT),true);
        var id=GaussDbGridWriter.identify(session(),table,CN);
        var writer=new GaussDbGridWriter(e->session());
        var value=com.fasterxml.jackson.databind.node.TextNode.valueOf(oid.equals("3802")?"[1,2]":oid.equals("1009")?"{one,two}":"修改人");
        var change=new Change(Operation.UPDATE,IntNode.valueOf(1),Map.of("n",value),Map.of("n",value));
        var receipt=writer.executeGrid(CN,table,id,List.of(change),()->{});
        check(receipt.state()==(mismatch?State.ROLLED_BACK:State.COMMITTED));
        check(mutations==1 && commits==(mismatch?0:1));
    }
    static void fieldCoverage() throws Exception {
        var samples=Map.of("json","{\"amount\": 1.00}", "int1","255", "numeric","9007199254740993.20",
                "bool","t", "date","2024-02-29", "time","18:30:45.123456", "float8","1.25",
                "bpchar","a ", "clob","长文本");
        var reader=new GaussDbGridOrigin();
        var planner=new GaussDbGridPlan();
        for (var entry:samples.entrySet()) {
            var probe=new GaussGridProbe();
            var type=Arrays.stream(PgGridType.values()).filter(t->t.cast.equals(entry.getKey())).findFirst().orElseThrow();
            probe.fieldOid=Integer.toString(type.oid);
            probe.central=type==PgGridType.INT1 || type==PgGridType.JSON;
            var md=proxy(Metadata.class,(p,m,a)->switch(m.getName()){
                case "getColumnCount" -> 2;
                case "getBaseSchemaName" -> "business";
                case "getBaseTableName" -> "stock";
                case "getBaseColumnName","getColumnLabel" -> (int)a[0]==1?"id":"n";
                case "getColumnType" -> (int)a[0]==1?Types.INTEGER:Types.OTHER;
                case "getColumnTypeName" -> entry.getKey();
                default -> throw new AssertionError(m);
            });
            var origin=reader.inspect(probe.session(),md,"SELECT * FROM business.stock");
            check(origin.denial()==null && origin.identity()!=null);
            var row=List.of(new Value(0,"1"),new Value(1,entry.getValue()));
            var add=planner.compile(origin,new WorkspaceExtension.Change(Action.INSERT,List.of(),row));
            check(add.template().contains("?::pg_catalog."+type.cast));
            var edit=planner.compile(origin,new WorkspaceExtension.Change(Action.UPDATE,row,List.of(row.getLast())));
            check(edit.template().contains("?::pg_catalog."+type.cast));
            var delete=planner.compile(origin,new WorkspaceExtension.Change(Action.DELETE,row,List.of()));
            check(delete.template().contains("IS NOT DISTINCT FROM"));
            if (type==PgGridType.JSON || type==PgGridType.NUMERIC)
                check(delete.template().contains("::pg_catalog.text COLLATE"));
            for (String invalid:switch(type) {
                case INT1 -> List.of("-1","256");
                case NUMERIC -> List.of("1e3","NaN");
                case BOOL -> List.of("maybe");
                case DATE -> List.of("2023-02-29");
                case TIME -> List.of("25:00:00");
                case FLOAT8 -> List.of("NaN","1e999");
                default -> List.<String>of();
            }) {
                try {
                    planner.compile(origin,new WorkspaceExtension.Change(Action.UPDATE,row,List.of(new Value(1,invalid))));
                    throw new AssertionError("invalid "+type);
                } catch (IllegalArgumentException expected) {}
            }
            probe.fieldOid="17";
            check("UNSUPPORTED_COLUMN".equals(reader.inspect(probe.session(),md,"SELECT * FROM business.stock").denial()));
        }
        check(PgWorkspaceStatements.sameValue("numeric","1","1.00"));
        check(!PgWorkspaceStatements.sameValue("numeric","1.005","1.01"));
        check(!PgWorkspaceStatements.sameValue("numeric","9007199254740993","9007199254740992"));
        check(!PgWorkspaceStatements.sameValue("json","null",null));
    }

    public static void main(String[] args) throws Exception {
        fieldCoverage();
        check(ServiceLoader.load(JdbcWorkspaceWriteProvider.class).stream()
              .anyMatch(p->p.type()==GaussDbGridWriter.class && p.get().gridOnly()));
        check(ServiceLoader.load(WorkspaceExtension.class).stream()
              .filter(p->p.type()==GaussDbGridOrigin.class || p.type()==GaussDbGridPlan.class).count()==2);
        var metadata=proxy(Metadata.class,(p,m,a)->switch(m.getName()){
            case "getColumnCount" -> 2;
            case "getBaseSchemaName" -> "business";
            case "getBaseTableName" -> "stock";
            case "getBaseColumnName","getColumnLabel" -> (int)a[0]==1?"id":"n";
            case "getColumnType" -> Types.INTEGER;
            default -> throw new AssertionError(m);
        });
        var connection=new GaussGridProbe().session();
        var reader=new GaussDbGridOrigin();
        var origin=reader.inspect(connection,metadata,"SELECT id,n FROM business.stock");
        check(origin.denial()==null && origin.identity()!=null && !origin.columns().getFirst().writable());
        String sorted = "SELECT id,n FROM business.stock ORDER BY ";
        check(reader.inspect(connection,metadata,sorted+"id").identity()!=null);
        check(reader.inspect(connection,metadata,sorted+"id DESC, n ASC LIMIT 10").identity()!=null);
        for (String invalid : List.of("other","abs(n)","1","id; SELECT 1","id,","n + 1"))
            check(reader.inspect(connection,metadata,sorted+invalid).denial()!=null);
        var restricted=new GaussGridProbe();
        restricted.selectOnly=true;
        var draft=reader.inspect(restricted.session(),metadata,"SELECT id,n FROM business.stock");
        check(draft.denial()==null && draft.identity()==null && draft.columns().size()==2);
        check(reader.inspect(connection,metadata,"SELECT id,n FROM business.other").denial()!=null);
        var before=List.of(new Value(0,"2"),new Value(1,"6"));
        var planner=new GaussDbGridPlan();
        var guarded=new GaussGridProbe();
        guarded.insertOnly=true;
        var limited=reader.inspect(guarded.session(),metadata,"SELECT id,n FROM business.stock");
        check(limited.columns().getLast().insertOnly() && !limited.columns().getLast().writable());
        planner.compile(limited,new WorkspaceExtension.Change(Action.INSERT,List.of(),before));
        try {
            planner.compile(limited,new WorkspaceExtension.Change(Action.UPDATE,before,List.of(new Value(1,"7"))));
            throw new AssertionError("update accepted");
        } catch (IllegalArgumentException expected) {}
        guarded.run(State.ROLLED_BACK,0);
        for (var oid:List.of("3802","3969","1009")) {
            new GaussGridProbe().typedRoundTrip(oid,false);
            new GaussGridProbe().typedRoundTrip(oid,true);
        }
        var typed=new Origin("demo","business","stock",List.of(origin.columns().getFirst(),
                new WorkspaceExtension.Column(1,"node_fields",Types.LONGVARCHAR,false,true),
                new WorkspaceExtension.Column(2,"creator",Types.NVARCHAR,false,true)),null,origin.identity());
        var original=List.of(new Value(0,"2"),new Value(1,"{}"),new Value(2,"创建人"));
        var changedFields=List.of(new Value(1,"[1,2]"),new Value(2,"修改人"));
        var typedUpdate=planner.compile(typed,new WorkspaceExtension.Change(Action.UPDATE,original,changedFields));
        check(typedUpdate.template().contains("?::pg_catalog.jsonb"));
        check(typedUpdate.template().contains("?::pg_catalog.nvarchar2"));
        check(typedUpdate.template().contains("::pg_catalog.text COLLATE"));
        check(!typedUpdate.template().contains("修改人") && !typedUpdate.template().contains("[1,2]"));
        var dated=new Origin("demo","business","stock",List.of(origin.columns().getFirst(),
                new WorkspaceExtension.Column(1,"created",Types.TIMESTAMP,false,true),
                new WorkspaceExtension.Column(2,"deleted",Types.SMALLINT,false,true)),null,origin.identity());
        var sample=List.of(new Value(0,"1"),new Value(1,"2026-12-20 11:30:00.123456"),new Value(2,"0"));
        var add=planner.compile(dated,new WorkspaceExtension.Change(Action.INSERT,List.of(),sample));
        check(add.template().contains("?::pg_catalog.timestamp") && add.template().contains("?::pg_catalog.int2"));
        var remove=planner.compile(dated,new WorkspaceExtension.Change(Action.DELETE,sample,List.of()));
        check(remove.template().contains("IS NOT DISTINCT FROM ?::pg_catalog.timestamp") && !remove.template().contains("COLLATE"));
        for(var invalid:List.of(new Value(1,"2026-02-30 01:01:01"),new Value(2,"32768"))) {
            try {
                planner.compile(dated,new WorkspaceExtension.Change(Action.UPDATE,sample,List.of(invalid)));
                throw new AssertionError();
            } catch(IllegalArgumentException expected) { }
        }
        var update=planner.compile(origin,new WorkspaceExtension.Change(Action.UPDATE,before,List.of(new Value(1,"7"))));
        check(update.template().contains("q.\"id\"") && update.template().contains("IS NOT DISTINCT FROM"));
        try {
            planner.compile(origin,new WorkspaceExtension.Change(Action.UPDATE,before,List.of(new Value(0,"4"))));
            throw new AssertionError();
        } catch(IllegalArgumentException expected) { }
        try {
            GaussDbGridWriter.validate(TABLE,List.of(BATCH.getFirst(),BATCH.getFirst()));
            throw new AssertionError();
        } catch(Rejection expected) { }
        new GaussGridProbe().run(State.COMMITTED,3);
        var stale=new GaussGridProbe(); stale.conflict=true; stale.run(State.ROLLED_BACK,2);
        var moved=new GaussGridProbe(); moved.changed=true; moved.run(State.ROLLED_BACK,0);
        var mismatch=new GaussGridProbe(); mismatch.coerced=true; mismatch.run(State.ROLLED_BACK,3);
        var denied=new GaussGridProbe(); denied.revoke=true; denied.run(State.ROLLED_BACK,3);
        var unknown=new GaussGridProbe(); unknown.disconnect=true; unknown.run(State.OUTCOME_UNKNOWN,3);
        System.out.println("PASS offline GaussDB grid registration, planning, identity, rollback and commit ambiguity");
    }
}
