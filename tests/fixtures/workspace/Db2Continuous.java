import io.github.rivomesh.api.*;
import io.github.rivomesh.cdc.*;
import java.util.*;
import java.lang.reflect.*;
import java.nio.file.*;
import java.sql.*;

class Db2Continuous {
    static final String url="jdbc:db2://localhost:50000/fixture";
    static final String route="DB2_READ_LOG_V1";
    static void check(boolean ok){ if(!ok) throw new AssertionError(); }
    static Connection jdbc() throws Exception {
        Connection db=new org.h2.Driver().connect("jdbc:h2:mem:fixture;DB_CLOSE_DELAY=-1",new Properties());
        try(var s=db.createStatement()){
            s.execute("CREATE SCHEMA IF NOT EXISTS FIXTURE");
            s.execute("CREATE TABLE IF NOT EXISTS FIXTURE.EVENTS(ID INTEGER NOT NULL PRIMARY KEY, NOTE INTEGER NOT NULL)");
            s.execute("CREATE SCHEMA IF NOT EXISTS SYSCAT");
            s.execute("CREATE TABLE IF NOT EXISTS SYSCAT.TABLES AS SELECT 'EVENTS' TABNAME, 'epoch' CREATE_TIME, 'FIXTURE' TABSCHEMA, 'T' TYPE");
        }
        var meta=db.getMetaData();
        return (Connection)Proxy.newProxyInstance(Db2Continuous.class.getClassLoader(),new Class[]{Connection.class},(p,m,a)->{
            if(m.getName().equals("getMetaData"))
                return Proxy.newProxyInstance(Db2Continuous.class.getClassLoader(),new Class[]{DatabaseMetaData.class},
                        (x,f,b)->f.getName().equals("getDatabaseProductVersion")?"SQL11059":f.invoke(meta,b));
            if(m.getName().equals("prepareStatement") && a[0].equals("VALUES CURRENT SERVER"))
                return db.prepareStatement("VALUES 'fixture'");
            return m.invoke(db,a);
        });
    }
    static JournalBoundSource open() throws Exception {
        var ns=List.of("FIXTURE");
        var tables=Map.of("FIXTURE",List.of("EVENTS"));
        var settings=new DatabaseSourceProvider.NativeSettings("lab",url,"reader","test",null,true,true,ns,tables);
        var configured=DatabaseSources.configuredSettings("IBM_DB2",settings,"fixture",Codec.JSON.createObjectNode().put("url",url));
        var context=new DatabaseSourceProvider.Context("test","host",100,ns,tables,(d,u,n,p,o)->{
            try {return jdbc();} catch(Exception e){throw new SQLException(e);}
        });
        return (JournalBoundSource)DatabaseSources.open("IBM_DB2",configured,context,route);
    }
    public static void main(String[] args)throws Exception {
        var root=Path.of(args[0]);
        var state=root.resolve("state");
        var scope=Codec.sha256(Codec.encode(List.of("lab",url,"reader","fixture","FIXTURE","EVENTS")));
        if(args.length==1) {
            NativeDelivery.reject(()->open());
            System.setProperty("rivomesh.db2."+scope+".reader",root.resolve("launch").toString());
        } else if(args[1].equals("reject")) {
            try {open();throw new AssertionError();}
            catch(IllegalStateException e) {check(args[2].equals(e.getMessage()));}
            return;
        }
        Files.writeString(state,"0");
        var txs=new ArrayList<SourceTransaction>();
        try(var source=open()){
            check(((ReplicationProfile.BoundCapture)source).captureRouteId().equals(route));
            source.bindGeneration("host");
            var start=source.position();
            try(var reader=source.stream(start,txs::add)) {
                reader.check();
                Files.writeString(state,"3");
                reader.check();
                check(txs.isEmpty());
                reader.check();
                reader.check();
                check(txs.size()==1 && txs.getFirst().streamGeneration.equals("host"));
            }
        }
        Files.writeString(state,"7");
        try(var source=open()){
            source.bindGeneration("host");
            var saved=txs.getFirst().position;
            source.validateFailover(saved,List.of());
            try(var reader=source.stream(saved,txs::add)){
                for(int i=0;i<7;i++)reader.check();
                check(txs.size()==2 && txs.getLast().changes.size()==2);
                check(txs.getLast().changes.getFirst().after.get(1).value.equals("-20"));
                check(txs.getLast().changes.getLast().operation==Change.Operation.DELETE);
                check(source.covers(txs.getLast().position,saved) && !source.includes(saved,txs.getLast().id));
                Files.writeString(state,"8");
                NativeDelivery.reject(reader::check);
                NativeDelivery.reject(reader::check);
            }
            Files.writeString(state,"1");
            NativeDelivery.reject(()->source.validateFailover(saved,List.of()));
        }
        System.out.println("PASS registered Db2 task, missing SDK, idle, growth, resume, rollback, delete, chain change, regression");
    }
}
