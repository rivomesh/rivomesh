import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import io.github.rivomesh.api.*;
import io.github.rivomesh.JdbcTableWorkspace;
import io.github.rivomesh.api.WorkspaceExtension.*;
import io.github.rivomesh.api.JdbcWorkspaceWriteProvider.*;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider.Endpoint;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider.Transport;
import java.sql.*;
import java.util.*;

/** Runs only against disposable databases initialized by grid-scalars.sh. */
public class GridScalarProbe {
    static void check(boolean ok,Object what){if(!ok)throw new AssertionError(what);}
    static final JsonNodeFactory json=JsonNodeFactory.instance;
    static JsonNode node(Type t,String v){
        if(v==null)return json.nullNode();
        return switch(t){
            case BIGINT,INTEGER -> json.numberNode(Long.parseLong(v));
            case TEXT -> json.textNode(v);
            default -> throw new AssertionError(t);
        };
    }
    static String query="SELECT * FROM fixture.sample";
    static Map<String,JsonNode> read(Connection db,Table table)throws Exception{
        var before=new HashMap<String,JsonNode>();
        try(var st=db.createStatement();var r=st.executeQuery(query)){
            check(r.next(),"missing row");
            for(var e:table.fields().entrySet())before.put(e.getKey(),node(e.getValue(),r.getString(e.getKey())));
            check(!r.next(),"duplicate row");
        }
        return before;
    }
    static void writerContracts() {
        var mysql = Set.of("MYSQL", "MARIADB", "PERCONA_SERVER", "TIDB", "POLARDB", "OCEANBASE");
        var expected = new TreeSet<>(mysql);
        expected.addAll(List.of("SQLSERVER", "H2_DATABASE"));
        for (var writer : ServiceLoader.load(JdbcWorkspaceWriteProvider.class)) {
            String name = writer.product();
            if (!expected.remove(name)) continue;
            check(writer.gridOnly() && writer.supportsDelete() && !writer.supportsDdl(), name+" grid capabilities");
            check(writer.supportsBatch() == !mysql.contains(name), name+" batch flag");
        }
        check(expected.isEmpty(), "missing grid writers "+expected);
    }
    static void plans(){
        writerContracts();
        var products=new TreeSet<String>();
        var sample=List.of(new WorkspaceExtension.Column(0,"id",Types.INTEGER,true,false),
                new WorkspaceExtension.Column(1,"amount",Types.NUMERIC,false,true),
                new WorkspaceExtension.Column(2,"created",Types.TIMESTAMP,false,true),
                new WorkspaceExtension.Column(3,"title",Types.VARCHAR,false,true));
        var origin=new Origin("audit","fixture","sample",sample,null);
        var values=List.of(new Value(0,"1"),new Value(1,"9007199254740993.23"),
                new Value(2,"2026-12-30 10:24:01"),new Value(3,"中文"));
        for(var extension:ServiceLoader.load(WorkspaceExtension.class)){
            if(!(extension instanceof Planner planner))continue;
            String name=planner.descriptor().product();
            check(products.add(name),"duplicate planner "+name);
            for(Action action:List.of(Action.INSERT,Action.UPDATE,Action.DELETE)){
                var before=action==Action.INSERT?List.<Value>of():values;
                var after=action==Action.INSERT?values:action==Action.UPDATE?values.subList(1,4):List.<Value>of();
                var statement=planner.compile(origin,new WorkspaceExtension.Change(action,before,after));
                check(statement.parameters().size()==before.size()+after.size(),name+" lost bindings");
                check(statement.parameters().contains(values.get(1)),name+" lost decimal precision");
            }
            try{
                planner.compile(origin,new WorkspaceExtension.Change(Action.UPDATE,values,List.of(new Value(1,"1.5e9"))));
                throw new AssertionError(name+" accepted invalid decimal");
            }catch(IllegalArgumentException expected){}
        }
        check(products.containsAll(List.of("GAUSSDB","MYSQL","SQLSERVER","H2_DATABASE","POSTGRESQL")),products);
        System.out.println("PASS typed INSERT/UPDATE/DELETE plans: "+products.size()+" products "+products);
    }
    public static void main(String[] args)throws Exception{
        if(args[0].equals("PLANS")){plans();return;}
        if(Set.of("H2_DATABASE","JDBC").contains(args[0])){
            try(var init=DriverManager.getConnection("jdbc:h2:file:"+args[1]+"/audit","sa","")){}
            var server=org.h2.tools.Server.createTcpServer("-tcpPort","0","-baseDir",args[1]).start();
            try{probe(args[0],server.getPort(),"sa","");}finally{server.stop();}
        }else probe(args[0],Integer.parseInt(args[1]),args[0].equals("POSTGRESQL")?"postgres":"root",System.getenv("GRID_PASSWORD"));
    }
    static void probe(String product,int port,String login,String pwd)throws Exception{
        boolean generic=product.equals("JDBC"),pg=product.equals("POSTGRESQL"),h2=generic||product.equals("H2_DATABASE"),mysql=!pg&&!h2;
        String idProduct=generic?"H2_DATABASE":product;
        var endpoint=new Endpoint("127.0.0.1",port,pg?"postgres":h2?"audit":"fixture",login,pwd,null,mysql?"DISABLED":"disable","grid_test");
        var transport=new Transport(null,null,false,(driver,url,user,password,opts)->{
            Properties props=new Properties();props.putAll(opts);
            props.setProperty("user",user);props.setProperty("password",password);
            try {return ((Driver)Class.forName(driver).getConstructor().newInstance()).connect(url,props);} catch(ReflectiveOperationException e){throw new SQLException(e);}
        },true);
        var reader=ServiceLoader.load(RestrictedJdbcQueryProvider.class).stream().map(p->p.get())
                .filter(p->idProduct.equals(p.product())).findFirst().orElseThrow();
        var writer=ServiceLoader.load(JdbcWorkspaceWriteProvider.class).stream().map(p->p.get())
                .filter(p->idProduct.equals(p.product())).findFirst().orElseThrow();
        var extensions=ServiceLoader.load(WorkspaceExtension.class).stream().map(p->p.get())
                .filter(p->idProduct.equals(p.descriptor().product())).toList();
        var inspect=(Lineage)extensions.stream().filter(p->p instanceof Lineage).findFirst().orElseThrow();
        var plan=(Planner)extensions.stream().filter(p->p instanceof Planner).findFirst().orElseThrow();
        if(generic){
            // Exercise the shared JDBC catalog, key lookup and writer independently of H2Grid.
            var profile=new JdbcTableWorkspace.Profile("JDBC","org.h2.Driver","jdbc:h2:tcp://",9092,null,
                    "",true,JdbcTableWorkspace.Page.LIMIT,"SELECT DATABASE()",
                    "SELECT TABLE_SCHEMA ws_owner, TABLE_NAME ws_name, TABLE_NAME ws_id FROM INFORMATION_SCHEMA.TABLES");
            inspect=new JdbcTableWorkspace.Lineage(profile){};
            plan=new JdbcTableWorkspace.Plan(profile){};
            writer=new JdbcTableWorkspace.Writer(profile){};
        }
        try(var db=reader.open(endpoint,transport);var st=db.createStatement()){
            if(!mysql)st.execute("CREATE SCHEMA fixture");
            st.execute("CREATE TABLE fixture.sample(id integer primary key, title varchar(80), amount decimal(22,2), flag "+
                    (mysql?"tinyint":"boolean")+", created "+(mysql?"datetime":"timestamp")+", d date"+
                    (pg?", doc jsonb, uid uuid, tags text[]":mysql?", doc json":"")+")"+(mysql?" ENGINE=InnoDB DEFAULT CHARSET=utf8mb4":""));
            Origin origin;
            try(var r=st.executeQuery(query)){
                origin=inspect.inspect(db,r.getMetaData(),query);
                if(origin.denial()!=null)for(int i=1;i<=r.getMetaData().getColumnCount();i++)
                    System.err.println(r.getMetaData().getColumnTypeName(i)+" "+r.getMetaData().getColumnType(i));
                check(origin.denial()==null && origin.identity()!=null,product+" origin "+origin.denial());
            }
            var types=new HashMap<String,Type>();
            var fields=new HashMap<String,JsonNode>();
            var input=new ArrayList<Value>();
            var key=origin.columns().getFirst();
            for(var c:origin.columns()){
                String v=switch(c.name().toLowerCase(Locale.ROOT)){
                    case "id" -> "1";
                    case "title" -> "测试";
                    case "amount" -> "9007199254740993.23";
                    case "flag" -> mysql?"1":"true";
                    case "created" -> "2026-12-30 10:24:01";
                    case "d" -> "2026-12-30";
                    case "doc" -> "{\"v\":1}";
                    case "uid" -> "233c615c-a05a-4d84-856f-7042bb04a088";
                    case "tags" -> "{one,two}";
                    default -> throw new AssertionError(c.name());
                };
                input.add(new Value(c.ordinal(),v));
                if(!c.key()){types.put(c.name(),c.bindingType());fields.put(c.name(),node(c.bindingType(),v));}
            }
            var table=new Table(origin.schema(),origin.table(),key.name(),key.bindingType(),types,true);
            var insert=plan.compile(origin,new WorkspaceExtension.Change(Action.INSERT,List.of(),input));
            var id=json.numberNode(1);
            var result=writer.executeGrid(endpoint,table,origin.identity(),List.of(
                new JdbcWorkspaceWriteProvider.Change(Operation.INSERT,id,fields,Map.of())),()->{},transport);
            check(result.state()==State.COMMITTED,product+" insert "+result.code());
            var proof=result.statement()!=null?result.statement():result.batch().getFirst();
            check(insert.template().equals(proof.sql()),"SQL drift");
            var before=read(db,table);
            var title=origin.columns().get(1).name();
            var amount=origin.columns().get(2).name();
            check(before.get(amount).asText().equals("9007199254740993.23"),"precision");
            var update=new JdbcWorkspaceWriteProvider.Change(Operation.UPDATE,id,Map.of(title,json.nullNode()),before);
            result=writer.executeGrid(endpoint,table,origin.identity(),List.of(update),()->{},transport);
            check(result.state()==State.COMMITTED,product+" update "+result.code());
            check(writer.executeGrid(endpoint,table,origin.identity(),List.of(update),()->{},transport).state()==State.ROLLED_BACK,"stale");
            var current=read(db,table);
            check(current.get(title).isNull(),"SQL NULL");
            var lossy=new JdbcWorkspaceWriteProvider.Change(Operation.UPDATE,id,Map.of(amount,json.textNode("1.235")),current);
            check(writer.executeGrid(endpoint,table,origin.identity(),List.of(lossy),()->{},transport).state()==State.ROLLED_BACK,"rounding");
            check(current.equals(read(db,table)),"rollback");
            var delete=new JdbcWorkspaceWriteProvider.Change(Operation.DELETE,id,Map.of(),current);
            result=writer.executeGrid(endpoint,table,origin.identity(),List.of(delete),()->{},transport);
            check(result.state()==State.COMMITTED,product+" delete "+result.code());
            st.execute("ALTER TABLE fixture.sample ADD COLUMN opaque "+(pg?"bytea":"varbinary(20)"));
            try(var r=st.executeQuery(query)){
                var denied=inspect.inspect(db,r.getMetaData(),query);
                check("UNSUPPORTED_COLUMN".equals(denied.denial()) && denied.identity()==null
                        && denied.unsupportedColumn().toLowerCase(Locale.ROOT).startsWith("opaque ("),product+" binary diagnostic");
            }
            System.out.println("PASS "+product+" grid CRUD, precision, stale row, rollback");
        }
    }
}
