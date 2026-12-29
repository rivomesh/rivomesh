import com.fasterxml.jackson.databind.node.IntNode;
import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.api.*;
import io.github.rivomesh.api.JdbcWorkspaceWriteProvider.*;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider.*;
import java.sql.*;
import java.util.*;
import static io.github.rivomesh.api.JdbcWorkspaceWriteProvider.Type.INTEGER;

/** Disposable fixtures only. Simulate the vendor catalog, never the grid transaction. */
public class JdbcTableProbe {
    static void require(boolean ok,Object detail){if(!ok)throw new AssertionError(detail);}
    static Change change(Operation op,int id,Integer after,Integer before){
        return new Change(op,IntNode.valueOf(id),after==null?Map.of():Map.of("qty",IntNode.valueOf(after)),
                before==null?Map.of():Map.of("qty",IntNode.valueOf(before)));
    }
    // H2 DB2 mode lacks the remote database special register.
    static Connection simulated(String product,String user)throws SQLException{
        String mode=switch(product){case "CLOUDBERRY" -> "PostgreSQL;DATABASE_TO_LOWER=TRUE";case "IBM_DB2" -> "DB2";case "SAP_HANA" -> "REGULAR";default -> "Oracle";};
        var real=DriverManager.getConnection("jdbc:h2:mem:probe;MODE="+mode,user,"");
        if(!Set.of("IBM_DB2","CLOUDBERRY").contains(product))return real;
        return proxy(Connection.class,real,product);
    }
    static <T> T proxy(Class<T> type,T target,String product){
        return type.cast(java.lang.reflect.Proxy.newProxyInstance(type.getClassLoader(),new Class<?>[]{type},(p,m,a)->{
            if(m.getName().equals("executeQuery")&&a!=null&&"VALUES CURRENT SERVER".equals(a[0]))a[0]="VALUES 'TEST'";
            if(product.equals("CLOUDBERRY")&&a!=null&&a.length>0&&a[0] instanceof String sql){
                if(m.getName().equals("prepareStatement")&&sql.startsWith("SELECT ws_owner,ws_name,ws_id"))
                    a[0]="SELECT 'app','ws_probe',42 WHERE ?='app' AND ?='ws_probe'";
                if(m.getName().equals("executeQuery")){
                    if(sql.contains("current_database()"))a[0]="SELECT 'test'";
                    if(sql.contains("version()"))a[0]="SELECT 'Cloudberry Database 2.2.0'";
                    if(sql.contains("current_setting('gp_role')"))a[0]="SELECT 'dispatch','UTF8','off'";
                }
            }
            try{
                var value=m.invoke(target,a);
                return m.getName().equals("createStatement")?proxy(Statement.class,(Statement)value,product):value;
            }catch(java.lang.reflect.InvocationTargetException e){throw e.getCause();}
        }));
    }
    public static void main(String[] args)throws Exception{
        String product=args[0];
        boolean simulated=args.length==1;
        String url=simulated?switch(product){
            case "CLOUDBERRY" -> "jdbc:postgresql://127.0.0.1:5432/test";
            case "ORACLE" -> "jdbc:oracle:thin:@//127.0.0.1:1521/TEST";
            case "IBM_DB2" -> "jdbc:db2://127.0.0.1:50000/TEST";
            case "SAP_HANA" -> "jdbc:sap://127.0.0.1:30015";
            default -> throw new IllegalArgumentException();
        }:args[1];
        var reader=ServiceLoader.load(RestrictedJdbcQueryProvider.class).stream().map(ServiceLoader.Provider::get)
                .filter(p->product.equals(p.product())).findFirst().orElseThrow();
        var writer=ServiceLoader.load(JdbcWorkspaceWriteProvider.class).stream().map(ServiceLoader.Provider::get)
                .filter(p->product.equals(p.product())).findFirst().orElseThrow();
        var origin=ServiceLoader.load(WorkspaceExtension.class).stream().map(ServiceLoader.Provider::get)
                .filter(p->p instanceof WorkspaceExtension.Lineage && product.equals(p.descriptor().product()))
                .map(WorkspaceExtension.Lineage.class::cast).findFirst().orElseThrow();
        var address=reader.address(url);
        require(address.host().equals("127.0.0.1"),"loopback required");
        String user=simulated?"APP":args[2],schema=user.toLowerCase(Locale.ROOT);
        var endpoint=new Endpoint(address.host(),address.port(),address.database(),user,System.getenv("OUTBOX_PASSWORD"),null,"disable","fixture");
        var transport=new Transport(null,null,false,simulated?(driver,jdbc,login,password,props)->
                simulated(product,user):JdbcConnections::open);
        try(var db=simulated?transport.jdbc().open(null,null,null,null,null):reader.open(endpoint,transport);
            var s=db.createStatement()){
            if(simulated){
                s.execute("CREATE SCHEMA APP");
                switch(product){
                    case "ORACLE" -> {
                        s.execute("CREATE SCHEMA SYS");
                        s.execute("CREATE VIEW SYS.DUAL AS SELECT 1 X");
                        s.execute("CREATE ALIAS SYS_CONTEXT AS 'String context(String a,String b){return \"TEST\";}'");
                        s.execute("CREATE VIEW ALL_OBJECTS AS SELECT 'APP' OWNER,'WS_PROBE' OBJECT_NAME,42 OBJECT_ID,'TABLE' OBJECT_TYPE,'N' TEMPORARY,NULL SUBOBJECT_NAME");
                    }
                    case "IBM_DB2" -> {
                        s.execute("CREATE SCHEMA SYSCAT");
                        s.execute("CREATE VIEW SYSCAT.TABLES AS SELECT 'APP' TABSCHEMA,'WS_PROBE' TABNAME,42 TABLEID,'T' TYPE,'APP' OWNER");
                    }
                    case "SAP_HANA" -> {
                        s.execute("CREATE SCHEMA SYS");
                        s.execute("CREATE VIEW SYS.M_DATABASE AS SELECT 'HXE' DATABASE_NAME");
                        s.execute("CREATE VIEW SYS.TABLES AS SELECT 'APP' SCHEMA_NAME,'WS_PROBE' TABLE_NAME,42 TABLE_OID,'FALSE' IS_SYSTEM_TABLE,'FALSE' IS_TEMPORARY,'FALSE' IS_USER_DEFINED_TYPE,'ROW' TABLE_TYPE");
                    }
                }
            }
            String relation=user+".ws_probe";
            String ddlName=product.equals("GBASE_8S")?"ws_probe":relation;
            s.execute("CREATE TABLE "+ddlName+" (id INTEGER NOT NULL PRIMARY KEY,qty INTEGER NOT NULL)");
            try{
                var tables=reader.queryTables(db,schema,"ws_probe");
                require(tables.size()==1,tables);
                var select=new Select(schema,"ws_probe",tables.getFirst().columns(),List.of(),128);
                require(reader.dialect().secure(db,x->{},endpoint.database(),user,select),"secure");
                require(!db.getAutoCommit(),"read transaction");
                db.rollback();
                db.setAutoCommit(true);
                String sql="SELECT * FROM "+ddlName;
                WorkspaceExtension.Origin src;
                try(var rs=s.executeQuery(sql)){
                    src=origin.inspect(db,rs.getMetaData(),sql);
                    require(src.identity()!=null,src.denial());
                    require(origin.inspect(db,rs.getMetaData(),"SELECT id FROM "+ddlName).denial()!=null,"partial");
                }
                require(origin.inspectRestricted(db,select,sql).identity().equals(src.identity()),"identity");
                var table=new Table(schema,"ws_probe","id",INTEGER,Map.of("qty",INTEGER),true);
                var insert=change(Operation.INSERT,1,3,null);
                var update=change(Operation.UPDATE,1,7,3);
                var delete=change(Operation.DELETE,1,null,7);
                var batch=List.of(insert,update);
                var result=writer.executeGrid(endpoint,table,src.identity(),batch,()->{},transport);
                require(result.state()==State.COMMITTED,result.code());
                require(writer.executeGrid(endpoint,table,src.identity(),List.of(change(Operation.INSERT,2,1,null),update),
                        ()->{},transport).state()==State.ROLLED_BACK,"stale");
                require(writer.executeGrid(endpoint,table,src.identity(),List.of(delete),
                        ()->{throw new IllegalStateException();},transport).state()==State.ROLLED_BACK,"revoked");
                try(var st=db.prepareStatement(reader.dialect().compile(select))){
                    st.setInt(1,10);
                    try(var rows=st.executeQuery()){require(rows.next()&&rows.getInt(2)==7&&!rows.next(),"rollback");}
                }
                require(writer.executeGrid(endpoint,table,src.identity(),List.of(delete),()->{},transport).state()==State.COMMITTED,"delete");
                System.out.println("PASS "+product+" "+(simulated?"simulation":"native")+" bounded query, lineage, CRUD, stale batch and revocation rollback");
            }finally{s.execute("DROP TABLE "+ddlName);}
        }
    }
}
