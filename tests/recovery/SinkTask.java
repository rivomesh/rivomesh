import java.sql.*;
import java.util.*;
import java.nio.file.*;
import org.h2.tools.Server;
import io.github.rivomesh.cdc.Codec;

/** Disposable loopback-only H2 source; the worker itself runs in a separate JVM. */
class SinkTask {
    static void await(Process worker, Connection sink, String sql, List<String> expected) throws Exception {
        SQLException failure=null;
        for(int n=0;n<300 && worker.isAlive();n++){
            try(var stmt=sink.createStatement();var rows=stmt.executeQuery(sql)){
                var actual=new ArrayList<String>();
                while(rows.next()) actual.add(rows.getLong(1)+"="+rows.getLong(2));
                if(actual.equals(expected)) return;
            }catch(SQLException e){failure=e;}
            Thread.sleep(250);
        }
        throw new AssertionError("target did not reach "+expected, failure);
    }

    static Connection connect(String url, String user, String password) throws Exception {
        for(int attempt=0;;attempt++){
            try { return DriverManager.getConnection(url,user,password); }
            catch(SQLException e){
                if(attempt>=160) throw e;
                Thread.sleep(500);
            }
        }
    }

    public static void main(String[] args)throws Exception{
        String product=args[0], url=args[1], user=args[2], password=System.getenv("OUTBOX_PASSWORD");
        String key=UUID.randomUUID().toString();
        var root=Path.of("").toAbsolutePath();
        var server=Server.createTcpServer("-tcpPort","0","-ifNotExists","-baseDir",root.toString()).start();
        try {
            String sourceUrl="jdbc:h2:tcp://127.0.0.1:"+server.getPort()+"/task";
            if(product.equals("H2_DATABASE")) url=sourceUrl.replace("/task","/sink");
            if(args.length>4) Class.forName(args[4]);
            try(var source=DriverManager.getConnection(sourceUrl,"sa",key);
                var s=source.createStatement();
                var sink=connect(url,user,product.equals("TIDB")?"":password)){
                String version=sink.getMetaData().getDatabaseProductVersion();
                if(Set.of("OCEANBASE","OPENGAUSS","GBASE_8C","KINGBASE").contains(product)){
                    try(var stmt=sink.createStatement();var rows=stmt.executeQuery("SELECT version()")){
                        rows.next();
                        version=rows.getString(1);
                    }
                }
                System.out.println("VERSION "+version.split("\n")[0]);
                if(product.equals("TIDB")) {
                    try(var setup=sink.createStatement()){setup.execute("ALTER USER 'root'@'%' IDENTIFIED BY '"+password+"'");}
                }
                s.execute("CREATE TABLE orders(id BIGINT PRIMARY KEY,n BIGINT NOT NULL)");
                s.execute("CREATE TABLE rm_cdc_head(table_name VARCHAR(64) PRIMARY KEY,epoch VARCHAR(64),last_seq BIGINT)");
                String feed="\"rm_cdc_ORDERS\"";
                s.execute("CREATE TABLE "+feed+"(_rm_epoch VARCHAR(64),_rm_seq BIGINT,_rm_ordinal INT,_rm_side VARCHAR(2),_rm_count INT,id BIGINT,n BIGINT,PRIMARY KEY(_rm_epoch,_rm_seq,_rm_ordinal,_rm_side))");
                s.execute("INSERT INTO orders VALUES(1,10)");
                s.execute("INSERT INTO rm_cdc_head VALUES('ORDERS','run',0)");
                var target=Map.of("id","target","product",product,"metadataSchema","sync_meta","url",url,"username",user,
                    "password",password,"syncMode","SNAPSHOT_AND_INCREMENTAL","mappings",Map.of("PUBLIC","recovery"));
                var config=Map.of("formatVersion",1,"nodeId","isolation","pipelineId","sink-restart",
                    "source",Map.of("type","H2_DATABASE","clusterId","source","database","TASK","topology","SINGLE",
                        "jdbc",Map.of("url",sourceUrl),"username","sa","password",key),
                    "databases",List.of("PUBLIC"),"sourceTables",Map.of("PUBLIC",List.of("ORDERS")),
                    "journal",Map.of("mode","LOCAL","path",root.resolve("local").toString()),"targets",List.of(target));
                Files.writeString(root.resolve("task.json"),Codec.JSON.writeValueAsString(config));
                String q=sink.getMetaData().getIdentifierQuoteString().trim();
                String read="SELECT * FROM "+q+"recovery"+q+"."+q+"ORDERS"+q+" ORDER BY 1";
                source.setAutoCommit(false);
                for(int phase=0;phase<2;phase++){
                    var worker=new ProcessBuilder("java","-Xmx256m","-cp",args[3],"io.github.rivomesh.Main","run","task.json")
                        .redirectErrorStream(true).redirectOutput(root.resolve("worker.log").toFile()).start();
                    try {
                        if(phase==0){
                            await(worker,sink,read,List.of("1=10"));
                            s.execute("INSERT INTO orders VALUES(2,20)");
                            s.execute("INSERT INTO "+feed+" VALUES('run',1,1,'I',1,2,20)");
                            s.execute("UPDATE rm_cdc_head SET last_seq=1");
                            source.commit();
                            await(worker,sink,read,List.of("1=10","2=20"));
                        }else await(worker,sink,read,List.of("1=11"));
                    }finally{
                        worker.destroyForcibly().waitFor();
                    }
                    if(phase==0){
                        s.execute("UPDATE orders SET n=11 WHERE id=1");
                        s.execute("DELETE FROM orders WHERE id=2");
                        s.execute("INSERT INTO "+feed+" VALUES('run',2,1,'U0',2,1,10),('run',2,1,'U1',2,1,11),('run',2,2,'D',2,2,20)");
                        s.execute("UPDATE rm_cdc_head SET last_seq=2");
                        source.commit();
                    }
                }
                if(product.equals("H2_DATABASE")) args[1]=url;
                JdbcDeliveryProbe.main(Arrays.copyOf(args,3));
                System.out.println("PASS "+product+" packaged snapshot insert crash offline update delete readback");
            }
        }finally{server.stop();}
    }
}
