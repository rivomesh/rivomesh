import io.github.rivomesh.api.*;
import io.github.rivomesh.cdc.*;
import java.nio.file.*;
import java.sql.*;
import java.util.*;

/** Dedicated Db2 LUW FIXTURE, with a trusted SDK launcher bound to DB2INST1.EVENTS. */
class Db2LiveReader {
    static String url;
    static String password=System.getenv("OUTBOX_PASSWORD");
    static Connection db() throws SQLException {
        return DriverManager.getConnection(url,"db2inst1",password);
    }
    static JournalBoundSource open() throws Exception {
        var ns=List.of("DB2INST1");
        var tables=Map.of("DB2INST1",List.of("EVENTS"));
        var settings=new DatabaseSourceProvider.NativeSettings("lab",null,"db2inst1",password,null,true,true,ns,tables);
        var configured=DatabaseSources.configuredSettings("IBM_DB2",settings,"FIXTURE",Codec.JSON.createObjectNode().put("url",url));
        var context=new DatabaseSourceProvider.Context("test","host",100,ns,tables,(d,u,n,p,o)->DriverManager.getConnection(u,n,p));
        var source=(JournalBoundSource)DatabaseSources.open("IBM_DB2",configured,context,"DB2_READ_LOG_V1");
        source.bindGeneration("host");
        return source;
    }
    static void check(boolean result){if(!result) throw new AssertionError();}
    public static void main(String[] args) throws Exception {
        url="jdbc:db2://127.0.0.1:"+Integer.parseInt(args[0])+"/FIXTURE";
        var scope=Codec.sha256(Codec.encode(List.of("lab",url,"db2inst1","FIXTURE","DB2INST1","EVENTS")));
        System.setProperty("rivomesh.db2."+scope+".reader",Path.of(args[1]).toRealPath().toString());
        var txs=new ArrayList<SourceTransaction>();
        try(var conn=db(); var sql=conn.createStatement()){
            try(var r=sql.executeQuery("SELECT COUNT(*) FROM EVENTS")){r.next();check(r.getLong(1)==0);}
            conn.setAutoCommit(false);
            try(var source=open()){
                var start=source.position();
                sql.executeUpdate("INSERT INTO EVENTS VALUES(1,10)");
                conn.commit();
                sql.executeUpdate("UPDATE EVENTS SET NOTE=999 WHERE ID=1");
                conn.rollback();
                try(var stream=source.stream(start,txs::add)){stream.check();}
                check(txs.size()==1 && txs.getFirst().changes.getFirst().after.get(1).value.equals("10"));
                System.out.println("PASS live insert and rollback");
            } finally {
                sql.executeUpdate("UPDATE EVENTS SET NOTE=-20 WHERE ID=1");
                sql.executeUpdate("DELETE FROM EVENTS WHERE ID=1");
                conn.commit();
            }
        }
        var saved=txs.getFirst().position;
        try(var source=open()){
            source.validateFailover(saved,List.of());
            try(var stream=source.stream(saved,txs::add)){stream.check();}
            check(txs.size()==2 && txs.getLast().changes.size()==2);
            check(txs.getLast().changes.getFirst().after.get(1).value.equals("-20"));
            check(txs.getLast().changes.getLast().operation==Change.Operation.DELETE);
            System.out.println("PASS offline update delete after reopen");
            NativeDelivery.reject(()->source.validateFailover(new SourcePosition(1,"IBM_DB2","changed",saved.getPayload()),List.of()));
            NativeDelivery.reject(()->source.validateFailover(new SourcePosition(1,"IBM_DB2",saved.getSourceId(),
                Map.of("restart","0/0","commit","0/0")),List.of()));
            System.out.println("PASS source identity and missing log rejection");
        }
    }
}
