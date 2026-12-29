import io.github.rivomesh.fidelity.*;
import io.github.rivomesh.api.FidelityProvider.*;
import java.sql.*;
import java.util.*;
import java.nio.ByteBuffer;

class PostgresPair extends Pairs {
    static final String ROUTE="LOGICAL_REPLICATION";
    static final PostgresRows PG=new PostgresRows();
    static JdbcImage plan(Description source,Description target){
        return PG.plan(ROUTE,NativeRows.Mode.BOTH,source,target,PG,source.root().children(),true);
    }
    static void tuple(ByteBuffer b,List<String> row){
        int n=b.getShort();
        assert n==row.size()-1;
        for(int i=0;i<n;i++){
            int tag=b.get();
            if(tag=='n'){assert row.get(i)==null;continue;}
            assert tag=='t';
            byte[] bytes=new byte[b.getInt()];
            b.get(bytes);
            String field=new String(bytes,java.nio.charset.StandardCharsets.UTF_8);
            if(i==10)field=java.time.LocalDateTime.parse(field.replace(' ','T')).toString();
            assert field.equals(row.get(i)):i+" "+field+" "+row.get(i);
        }
    }
    static void logical(Statement q,List<String> before,List<String> after)throws Exception{
        String order="";
        try(var r=q.executeQuery("SELECT data FROM pg_logical_slot_get_binary_changes('fd_slot',NULL,NULL,'proto_version','1','publication_names','fd_pub')")){
            while(r.next()){
                var b=ByteBuffer.wrap(r.getBytes(1));
                char op=(char)b.get();
                if(op=='R'||op=='Y')continue;
                order+=op;
                if(op=='B'||op=='C')continue;
                b.getInt();
                if(before!=null){assert b.get()=='O';tuple(b,before);}
                if(after!=null){assert b.get()=='N';tuple(b,after);}
                assert !b.hasRemaining();
            }
        }
        assert order.equals(before==null?"BIC":after==null?"BDC":"BUC"):order;
    }
    public static void main(String[] args)throws Exception{
        Properties props=new Properties();
        props.setProperty("user","postgres");props.setProperty("password",System.getenv("POSTGRES_PASSWORD"));
        try(var db=new org.postgresql.Driver().connect(args[0],props);var q=db.createStatement()){
            q.execute("CREATE TYPE priority AS ENUM ('high','low'); CREATE DOMAIN positive AS integer CHECK(VALUE>0)");
            q.execute("CREATE TABLE src(id integer PRIMARY KEY,s smallint,v varchar(8),n numeric(12,2),u uuid,j json,b jsonb,e priority,d positive,a int4[],t timestamp(6),rounded numeric(6,-2),g integer GENERATED ALWAYS AS (id+2) STORED)");
            q.execute("ALTER TABLE src REPLICA IDENTITY FULL; CREATE PUBLICATION fd_pub FOR TABLE src");
            q.execute("CREATE TABLE existing (LIKE src INCLUDING ALL)");
            q.execute("INSERT INTO src VALUES (1,-32768,'测试',-1.20,gen_random_uuid(),'{ \"a\":1,\"a\":2 }','{\"b\":1.230}','high',1,'[0:2]={1,NULL,5}','2026-12-29 11:02:03.000004',12345)");
            q.execute("SELECT pg_create_logical_replication_slot('fd_slot','pgoutput')");
            q.execute("CREATE TABLE fresh (LIKE src INCLUDING ALL)");
            var from=PG.inspect(db,"public","src","1");
            db.setAutoCommit(false);
            var targets=List.of("fresh","existing");
            var source=plan(from,from);
            var first=row(db,source,"src",1);
            assert first.get(9).equals("[0:2]={1,NULL,5}") && first.get(11).equals("12300");
            for(String t:targets){
                var to=PG.inspect(db,"public",t,"1");
                apply(db,plan(from,to),to,t,null,first);
            }
            q.execute("DELETE FROM src");db.rollback();
            for(String change:List.of("INSERT INTO src(id) VALUES (2)","UPDATE src SET e='low',v='',a='[-1:0]={9,10}' WHERE id=2","DELETE FROM src WHERE id=2")){
                var before=row(db,source,"src",2);
                q.execute(change);db.commit();
                var after=row(db,source,"src",2);
                logical(q,before,after);
                for(String t:targets){
                    var to=PG.inspect(db,"public",t,"1");
                    apply(db,plan(from,to),to,t,before,after);
                    try(var r=q.executeQuery("SELECT NOT EXISTS (SELECT * FROM src lhs FULL JOIN "+t+" rhs USING(id) WHERE row_to_json(lhs)::text IS DISTINCT FROM row_to_json(rhs)::text)")){
                        assert r.next()&&r.getBoolean(1);
                    }
                }
            }
            q.execute("CREATE TYPE changed AS ENUM ('low','high'); CREATE DOMAIN changed_d AS integer CHECK (VALUE>=0)");
            q.execute("ALTER TABLE existing ALTER e TYPE changed USING e::text::changed");
            reject("DEFINITION_e",()->plan(from,PG.inspect(db,"public","existing","1")));
            q.execute("ALTER TABLE fresh ALTER d TYPE changed_d");
            reject("DEFINITION_d",()->plan(from,PG.inspect(db,"public","fresh","1")));
            q.execute("CREATE TABLE other(id int,b point)");
            reject("UNKNOWN_TYPE",()->PG.inspect(db,"public","other","1"));
            System.out.println("PASS PG native catalog, pgoutput before/after, generated, negative scale, bounds, enum/domain drift");
        }
    }
}
