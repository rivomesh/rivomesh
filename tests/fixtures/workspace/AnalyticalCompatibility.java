import io.github.rivomesh.AnalyticalReader;
import io.github.rivomesh.api.*;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider.*;
import io.github.rivomesh.cdc.*;
import java.sql.*;
import java.util.*;
import java.util.concurrent.*;

/** Shared SQL and publication contract. No vendor transport or server is simulated as live evidence. */
class AnalyticalCompatibility {
    static final String URL="jdbc:h2:mem:analytics;MODE=MySQL;DATABASE_TO_LOWER=TRUE";
    static class Local extends AnalyticalReader.Jdbc {
        Local(String product){super(product,"jdbc:test://",9000,"","");}
        protected Connection connect(Endpoint e)throws Exception{return DriverManager.getConnection(URL);}
    }
    static void check(boolean valid){if(!valid)throw new AssertionError();}
    static void gap(SourceAdapter feed, SourcePosition position)throws Exception{
        try{feed.validateFailover(position,List.of());throw new AssertionError("invalid publication accepted");}
        catch(IllegalStateException expected){check("SOURCE_LOG_GAP".equals(expected.getMessage()));}
    }
    static void readback(Statement sql,List<Integer> expected)throws Exception{
        var actual=new ArrayList<Integer>();
        try(var rows=sql.executeQuery("SELECT id FROM warehouse.mirror ORDER BY id")){
            while(rows.next()) actual.add(rows.getInt(1));
        }
        check(actual.equals(expected));
    }
    public static void main(String[] args)throws Exception{
        try(var db=DriverManager.getConnection(URL);var sql=db.createStatement()){
            sql.execute("CREATE SCHEMA warehouse");
            sql.execute("CREATE TABLE warehouse.orders(id int primary key)");
            sql.execute("INSERT INTO warehouse.orders VALUES (1),(2)");
            sql.execute("CREATE TABLE warehouse.rm_feed_head(table_name varchar,epoch varchar,last_seq bigint)");
            for(String shard:List.of("a","b"))
                sql.execute("CREATE TABLE warehouse.part_"+shard+"(epoch varchar,seq bigint,row_no int,row_count int,image_json varchar)");
            sql.execute("CREATE VIEW warehouse.rm_feed_orders AS SELECT * FROM warehouse.part_a UNION ALL SELECT * FROM warehouse.part_b");
            sql.execute("CREATE TABLE warehouse.mirror(id int primary key)");
            sql.execute("CREATE TABLE warehouse.receipt(tx varchar primary key)");
            sql.execute("INSERT INTO warehouse.rm_feed_head VALUES ('orders','v1',1)");
            sql.execute("INSERT INTO warehouse.part_a VALUES ('v1',1,1,1,'[\"3\"]')");
            for(var product:List.of("DORIS","STARROCKS","GBASE_8A","HIVE","CLICKHOUSE")){
                var provider=(StructuredQueryProvider)Objects.requireNonNull(PublishedAppendFeed.find(product));
                String prefix=switch(product){
                    case "HIVE" -> "jdbc:hive2://";
                    case "GBASE_8A" -> "jdbc:gbase://";
                    case "CLICKHOUSE" -> "http://";
                    default -> "jdbc:mysql://";
                };
                var address=provider.address(prefix+"localhost/warehouse");
                var e=new Endpoint(address.host(),address.port(),address.database(),"app","",null,"disable","test");
                var reader=new Local(product);
                var columns=reader.tables(e,"warehouse","orders").getFirst().columns();
                var select=new Select("warehouse","orders",columns,columns,128);
                check(reader.read(e,select,List.of(2),1).equals(List.of(List.of("2"))));
                check(reader.tables(e,"other","orders").isEmpty());
                try{reader.read(e,select,List.of("1 OR 1=1"),1);throw new AssertionError();}
                catch(SQLException expected){check(expected.getMessage().equals("INVALID_ANALYTICAL_PARAMETER"));}
                var table=new TableSchema();
                table.database="warehouse";table.name="orders";table.id="orders";table.sourceEngine=product;
                var col=new TableSchema.Column();col.name="id";col.type=TableSchema.Type.INT64;table.columns.add(col);
                var base=(SourceAdapter)java.lang.reflect.Proxy.newProxyInstance(SourceAdapter.class.getClassLoader(),
                    new Class[]{SourceAdapter.class},(p,m,a)->switch(m.getName()){
                        case "discover" -> List.of(table);
                        case "type" -> product;
                        case "position" -> new io.github.rivomesh.api.SourcePosition(1,product,"test",Map.of());
                        case "close", "checkTopology" -> null;
                        default -> throw new AssertionError(m.getName());
                    });
                sql.execute("DELETE FROM warehouse.part_a WHERE seq>1");
                sql.execute("DELETE FROM warehouse.part_b");
                sql.execute("DELETE FROM warehouse.mirror");
                sql.execute("DELETE FROM warehouse.receipt");
                sql.execute("INSERT INTO warehouse.mirror SELECT * FROM warehouse.orders");
                sql.execute("UPDATE warehouse.rm_feed_head SET last_seq=1");
                SourcePosition one;
                try(var feed=reader.attach(base,"jdbc:test://localhost/warehouse","app","","test",8)){
                    var zero=feed.position();

                    var queue=new LinkedBlockingQueue<SourceTransaction>();
                    try(var stream=feed.stream(zero,queue::add)){
                        var tx=queue.poll(3,TimeUnit.SECONDS);
                        stream.check();
                        check(tx!=null&&tx.changes.getFirst().after.getFirst().value.equals("3"));
                        check(feed.includes(tx.position,tx.id));
                        one=tx.position;
                        check(sql.executeUpdate("INSERT INTO warehouse.mirror VALUES ("+Integer.parseInt(tx.changes.getFirst().after.getFirst().value)+")")==1);
                    }
                    check(!feed.covers(feed.position(),one));
                    sql.execute("UPDATE warehouse.rm_feed_head SET last_seq=2");
                    try{feed.validateFailover(one,List.of());throw new AssertionError();}
                    catch(IllegalStateException expected){check(expected.getMessage().equals("SOURCE_LOG_GAP"));}
                    sql.execute("""
                        INSERT INTO warehouse.part_b VALUES ('v1',2,2,2,'{"op":"D","before":["4"]}')
                        """);
                    // The second shard is visible first. No prefix of a batch may be returned.
                    gap(feed,one);
                    sql.execute("""
                        INSERT INTO warehouse.part_a VALUES ('v1',2,1,2,'{"op":"U","before":["3"],"after":["4"]}')
                        """);
                    sql.execute("INSERT INTO warehouse.part_b SELECT * FROM warehouse.part_a WHERE seq=2");
                    gap(feed,one);
                    sql.execute("DELETE FROM warehouse.part_b WHERE row_no=1");
                }
                SourcePosition committed=null;
                for(int attempt=0;attempt<3;attempt++){
                    var queue=new LinkedBlockingQueue<SourceTransaction>();
                    try(var feed=reader.attach(base,"jdbc:test://localhost/warehouse","app","","test",8);
                        var stream=feed.stream(one,queue::add);
                        var target=DriverManager.getConnection(URL);var writer=target.createStatement()){
                        var tx=queue.poll(3,TimeUnit.SECONDS);
                        stream.check();
                        check(tx!=null&&tx.changes.size()==2&&tx.changes.getFirst().operation==Change.Operation.UPDATE
                            &&tx.changes.getLast().operation==Change.Operation.DELETE
                            &&tx.changes.getFirst().after.equals(tx.changes.getLast().before));
                        target.setAutoCommit(false);
                        try(var receipt=target.prepareStatement("INSERT INTO warehouse.receipt VALUES (?)")){
                            receipt.setString(1,tx.id);
                            receipt.executeUpdate();
                        }catch(SQLIntegrityConstraintViolationException duplicate){
                            check(attempt==2&&tx.position.equals(committed));
                            target.rollback();
                            continue;
                        }
                        check(attempt<2);
                        var update=tx.changes.getFirst();
                        check(writer.executeUpdate("UPDATE warehouse.mirror SET id="+Integer.parseInt(update.after.getFirst().value)
                            +" WHERE id="+Integer.parseInt(update.before.getFirst().value))==1);
                        if(attempt==0){
                            target.rollback();
                            readback(sql,List.of(1,2,3));
                            continue;
                        }
                        check(writer.executeUpdate("DELETE FROM warehouse.mirror WHERE id="
                            +Integer.parseInt(tx.changes.getLast().before.getFirst().value))==1);
                        target.commit();
                        committed=tx.position;
                    }
                }
                readback(sql,List.of(1,2));
                try(var feed=reader.attach(base,"jdbc:test://localhost/warehouse","app","","test",8)){
                    feed.validateFailover(committed,List.of(one));
                    sql.execute("UPDATE warehouse.rm_feed_head SET last_seq=1");
                    // Even a reader whose durable cursor is still at one saw head two.
                    gap(feed,one);
                    gap(feed,committed);
                    sql.execute("UPDATE warehouse.rm_feed_head SET last_seq=2");
                    sql.execute("UPDATE warehouse.rm_feed_head SET epoch='replaced'");
                    gap(feed,one);
                    sql.execute("UPDATE warehouse.rm_feed_head SET epoch='v1'");
                }
                System.out.println("PASS "+product+" simulated shard recovery, target rollback, replay and source replacement");
                System.out.println("PASS "+product+" endpoint and simulated shared read/append contract");
            }
        }
    }
}
