import io.github.rivomesh.api.FidelityProvider;
import io.github.rivomesh.api.FidelityProvider.*;
import io.github.rivomesh.fidelity.*;
import java.sql.*;
import java.util.*;
import static io.github.rivomesh.fidelity.NativeRows.Mode.*;

/** Real H2 objects, or explicitly simulated vendor declarations over PostgreSQL and H2 storage. */
class SqlMatrix extends Pairs {
    static final Map<String,NativeRows> providers=new TreeMap<>();
    static {
        for(var service:ServiceLoader.load(FidelityProvider.class)){
            if(service instanceof NativeRows p && providers.put(p.product(),p)!=null)throw new AssertionError();
        }
        assert providers.size()==13;
    }
    static Description rowShape(Scope scope,List<Descriptor> fields){
        return new Description(1,scope,new Descriptor("ROW","business","native-row-v1","ROW",
                Map.of("primaryKey","id","charset","UTF8"),fields,"JDBC"));
    }
    static Description describe(Connection db, String table, NativeRows p, String dialect, String topology,
                                String names)throws Exception{
        try(var q=db.createStatement();var r=q.executeQuery("SELECT * FROM "+table+" WHERE 1=0")){
            var meta=r.getMetaData();
            boolean h2=p.product().equals("H2_DATABASE");
            var scope=new Scope(p.product(),h2?db.getMetaData().getDatabaseProductVersion():"simulation-1",
                    dialect,topology,table,"1");
            if(h2)return p.inspect(scope,meta,Map.of("primaryKey","id","charset","UTF8"));
            var types=names.split(" ");
            assert types.length==meta.getColumnCount();
            var fields=new ArrayList<Descriptor>();
            for(int i=1;i<=types.length;i++)
                fields.add(p.column(meta.getColumnLabel(i),types[i-1],meta.getPrecision(i)+","+meta.getScale(i),
                        Map.of("nullability",String.valueOf(meta.isNullable(i)))));
            return rowShape(scope,fields);
        }
    }
    static void pair(Connection db,String product,String dialect,String topology,String routes,String names,
                     String ddl,String values,String update)throws Exception{
        NativeRows reader=providers.get(product);
        boolean cross=product.equals("GAUSSDB")&&topology.equals("CROSS");
        if(cross)topology="SINGLE";
        NativeRows writer=cross?providers.get("POSTGRESQL"):reader;
        try(var q=db.createStatement()){
            q.execute("DROP TABLE IF EXISTS origin");
            q.execute("DROP TABLE IF EXISTS copied");
            q.execute("CREATE TABLE origin("+ddl+")");
            q.execute("CREATE TABLE copied("+ddl+")");
            var src=describe(db,"origin",reader,dialect,topology,names);
            var dst=describe(db,"copied",writer,dialect,"SINGLE",
                    cross?names.replace("nvarchar2","varchar").replace("clob","text"):names);
            var fields=src.root().children();
            var mapped=dst.root().children();
            for(String route:routes.split(" ")){
                boolean logOnly=route.equals("DB2_READ_LOG_V1")||topology.equals("DN");
                var mode=logOnly?INCREMENTAL:BOTH;
                if(logOnly)reject("NO_",()->reader.plan(route,BOTH,src,dst,writer,fields,true));
                var codec=reader.plan(route,mode,src,dst,writer,fields,!cross);
                assert codec.grade()==(cross?Grade.LOSSLESS:Grade.EXACT);
                if(cross)reject("NOT_EXACT",()->reader.plan(route,mode,src,dst,writer,fields,true));
                reject("DECODER_DRIFT",()->reader.plan(route,mode,src,dst,writer,fields.subList(1,fields.size()),false));
                var decoder=new ArrayList<>(fields);
                decoder.set(1,fields.getFirst());
                reject("DECODER_DRIFT",()->reader.plan(route,mode,src,dst,writer,decoder,false));
                reject("PLAN_DRIFT",()->codec.check(src,dst,route+"_other",mode));
                var attributes=new HashMap<>(dst.root().parameters());
                attributes.put("charset","ASCII");
                var wrong=new Description(1,dst.scope(),new Descriptor("ROW","copied","native-row-v1","ROW",attributes,mapped,"JDBC"));
                reject("STRUCTURE",()->reader.plan(route,mode,src,wrong,writer,fields,false));
                var changed=new ArrayList<>(mapped);
                var col=mapped.getLast();
                var params=new HashMap<>(col.parameters());
                params.put("modifiers","1,0");
                changed.set(mapped.size()-1,new Descriptor("COLUMN",col.name(),col.nativeDefinition(),col.logicalType(),params,List.of(),col.encoding()));
                reject("DEFINITION",()->reader.plan(route,mode,src,rowShape(dst.scope(),changed),writer,fields,false));
                if(!logOnly)reader.plan(route,SNAPSHOT,src,dst,writer,List.of(),!cross);
                reader.plan(route,INCREMENTAL,src,dst,writer,fields,!cross);
                if(product.equals("OPENGAUSS")){
                    var drift=new Scope(product,"simulation-1","A",topology,"copied","1");
                    reject("DIALECT",()->reader.plan(route,mode,src,rowShape(drift,mapped),writer,fields,true));
                }
                if(product.equals("GAUSSDB")){
                    var bad=new ArrayList<>(mapped);
                    bad.set(5,writer.column("a",cross?"text":"nvarchar2","8",Map.of()));
                    reject("TYPE",()->reader.plan(route,mode,src,rowShape(dst.scope(),bad),writer,fields,false));
                }
                q.execute("DELETE FROM origin");q.execute("DELETE FROM copied");
                q.execute("INSERT INTO origin VALUES (1,"+values+")");
                db.commit();
                var first=row(db,codec,"origin",1);
                // On incremental-only routes this is the first committed after-image, never a baseline.
                if(logOnly)reject("NO_",()->reader.plan(route,SNAPSHOT,src,dst,writer,List.of(),true));
                apply(db,codec,dst,"copied",null,first);
                q.execute("DELETE FROM origin WHERE id=1");db.rollback();
                assert first.equals(row(db,codec,"origin",1));
                q.execute("INSERT INTO origin(id) VALUES(2)");db.commit();
                var nullable=row(db,codec,"origin",2);
                apply(db,codec,dst,"copied",null,nullable);
                q.execute("UPDATE origin SET "+update+" WHERE id=1");db.commit();
                var next=row(db,codec,"origin",1);
                if(product.equals("ORACLE")||product.equals("SQLSERVER")||product.equals("DM")){
                    String lossy=switch(product){
                        case "ORACLE" -> "UPDATE copied SET lobval=substring(lobval,1,100) WHERE id=1";
                        case "SQLSERVER" -> "UPDATE copied SET tz=cast(tz AS timestamp(6) with time zone) WHERE id=1";
                        default -> "UPDATE copied SET note='?' WHERE id=1";
                    };
                    try(var probe=db.prepareStatement("SELECT * FROM copied WHERE id=1");
                        var mutate=db.prepareStatement(lossy)){
                        reject("READBACK_MISMATCH",()->codec.apply(probe,mutate,first,next));
                        assert row(db,codec,"copied",1).equals(first);
                    }
                }
                assert !next.equals(first);
                reject("STALE_BEFORE",()->apply(db,codec,dst,"copied",next,null));
                apply(db,codec,dst,"copied",first,next);
                q.execute("DELETE FROM origin WHERE id=2");db.commit();
                apply(db,codec,dst,"copied",nullable,null);
                try(var results=q.executeQuery("SELECT * FROM copied")){
                    assert results.next() && results.getInt(1)==1;
                    if(product.equals("ORACLE"))assert results.getString("lobval").length()==70001;
                    if(product.equals("SQLSERVER"))assert results.getObject("tz",java.time.OffsetDateTime.class).toString().endsWith("123456700+05:30");
                    if(product.equals("H2_DATABASE")){
                        assert results.getObject("tz",java.time.OffsetDateTime.class).getOffset().getTotalSeconds()==19800;
                        assert Arrays.equals((Object[])results.getArray("arr").getArray(),new Object[]{7,null,-1});
                    }
                    if(product.equals("OSCAR"))assert results.getString("padded").length()==8;
                    if(product.equals("OPENGAUSS"))assert first.getLast().equals("");
                    if(product.equals("GAUSSDB"))assert results.getString("a").startsWith("[0:1]=");
                    assert !results.next();
                }
                System.out.println("PASS "+product+" -> "+writer.product()+" "+topology+" "+route+" "+mode+" "+codec.grade());
            }
        }
    }
    static final String OUT="TRANSACTIONAL_OUTBOX";
    static void pg(Connection c)throws Exception{
        for(String topology:List.of("SINGLE","CN","DN","CROSS"))
            pair(c,"GAUSSDB","PG",topology,"LOGICAL_REPLICATION","int4 numeric nvarchar2 clob bytea _text jsonb timestamptz",
                "id int primary key,n numeric(20,6),v varchar(8),large_text text,raw bytea,a text[],j jsonb,t timestamptz",
                "99999999999999.120000,'中文',repeat('x',70000),decode('ff00','hex'),'[0:1]={NULL,ab}','{\"n\":1.20}','2026-12-29 01:02:03.000001+05:30'",
                "n=-0.000001,v=''");
        pair(c,"OPENGAUSS","PG","SINGLE","LOGICAL_REPLICATION","int4 numeric timestamp varchar",
            "id int primary key,n numeric(12,2),t timestamp(6),v varchar(8)","1.20,'2026-12-29 01:02:03.000004',''","v=NULL");
        pair(c,"KINGBASE","PG","SINGLE",OUT+" KINGBASE_DECODERBUFS_V1","int4 varchar numeric",
            "id int primary key,v varchar(8),n numeric(12,2)","'中文',-0.10","n=9999999999.99");
        pair(c,"GBASE_8C","PG","SINGLE",OUT+" GBASE8C_MPPDB_V1","int4 varchar bytea",
            "id int primary key,v varchar(8),b bytea","'中文',decode('ff00','hex')","b=decode('00','hex')");
    }
    static void local(Connection c)throws Exception{
        pair(c,"ORACLE","ORACLE","SINGLE","TRANSACTION_LOG","NUMBER NUMBER DATE RAW CLOB",
            "id numeric(9) primary key,n numeric(20,6),dt timestamp(0),rawval varbinary(8),lobval clob",
            "99999999999999.123456,timestamp '2026-12-29 11:12:13',X'ff00',repeat('x',70000)","lobval=lobval||'y'");
        reject("NEGATIVE_SCALE",()->providers.get("ORACLE").column("n","NUMBER","20,-2",Map.of()));
        pair(c,"SQLSERVER","TSQL","SINGLE","DATABASE_CDC","int datetime2 uniqueidentifier nvarchar datetimeoffset",
            "id int primary key,ts timestamp(7),g uuid,v varchar(8),tz timestamp(7) with time zone",
            "timestamp '2026-12-29 01:02:03.1234567',random_uuid(),'中文',timestamp with time zone '2026-12-29 01:02:03.1234567+05:30'","v='next'");
        pair(c,"IBM_DB2","DB2","SINGLE",OUT+" DB2_READ_LOG_V1","INTEGER VARCHAR DECFLOAT TIMESTAMP",
            "id int primary key,v varchar(8),n decfloat(34),t timestamp(6)","NULL,1.234567890123456789012345678901234E+45,timestamp '2026-12-29 11:12:13.123456'","v=''");
        pair(c,"DM","DM","SINGLE",OUT+" DM_LOGMNR_V1","INT VARCHAR2 NUMBER",
            "id int primary key,note varchar2(8),n numeric(12,2)","'中文',1.23","n=-0.01");
        pair(c,"GBASE_8S","GBASE_8S","SINGLE",OUT+" GBASE8S_CDC_V66","SERIAL MONEY INTERVAL DATETIME",
            "id int generated by default as identity primary key,n numeric(12,2),span interval day to second(5),dt timestamp(5)",
            "1.25,interval '1 02:03:04.12345' day to second(5),timestamp '2026-12-29 01:02:03.12345'","n=2.50");
        pair(c,"OSCAR","OSCAR","SINGLE",OUT,"INTEGER DECIMAL CHAR TIMESTAMP",
            "id int primary key,n numeric(12,2),padded char(8),dt timestamp(6)","1.25,'xy ',timestamp '2026-12-29 01:02:03.000001'","n=2.10");
        pair(c,"SAP_HANA","HANA","SINGLE",OUT,"INTEGER NVARCHAR SECONDDATE SMALLDECIMAL",
            "id int primary key,v nvarchar(8),dt timestamp(0),n decfloat(16)","'中文',timestamp '2026-12-29 10:11:12',0.00123","n=0.000001");
        pair(c,"H2_DATABASE","H2","SINGLE",OUT,"",
            "id int primary key,u uuid,arr integer array,j json,tz timestamp(6) with time zone",
            "random_uuid(),array[7,NULL,-1],JSON '{\"a\":123.40}',timestamp with time zone '2026-12-29 01:02:03.123456+05:30'","j=JSON 'null'");
    }
    static void oscarMetadata()throws Exception{
        var driver=new javax.sql.rowset.RowSetMetaDataImpl();
        var names=List.of("int4","numeric","char","timestamp");
        driver.setColumnCount(names.size());
        for(int i=1;i<=names.size();i++){
            driver.setColumnLabel(i,i==1?"id":"v"+i);
            driver.setColumnTypeName(i,names.get(i-1));
        }
        var scope=new Scope("OSCAR","simulation-1","OSCAR","SINGLE","sample","1");
        var provider=providers.get("OSCAR");
        var evidence=Map.of("primaryKey","id");
        var fields=provider.inspect(scope,driver,evidence).root().children();
        assert fields.stream().map(Descriptor::nativeDefinition).toList().equals(List.of("INTEGER","DECIMAL","CHAR","TIMESTAMP"));
        assert fields.stream().map(f->f.parameters().get("driverType")).toList().equals(names);
        driver.setColumnTypeName(4,"timestamptz");
        reject("UNKNOWN_TYPE",()->provider.inspect(scope,driver,evidence));
    }
    public static void main(String[] args)throws Exception{
        oscarMetadata();
        if(args.length==0){
            try(var db=DriverManager.getConnection("jdbc:h2:mem:business;DATABASE_TO_LOWER=TRUE")){
                db.setAutoCommit(false);local(db);
            }
        }else{
            Properties props=new Properties();props.setProperty("user","postgres");props.setProperty("password",System.getenv("POSTGRES_PASSWORD"));
            try(var db=new org.postgresql.Driver().connect(args[0],props)){db.setAutoCommit(false);pg(db);}
        }
    }
}
