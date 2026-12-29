import java.sql.*;
import java.util.*;

class OscarSubscription {
    static final OscarCdcWindow reader = new OscarCdcWindow("SYSDBA","ORDERS","RM_FEED","ID","N");
    public static void main(String[] args) throws Exception {
        Class.forName("com.oscar.Driver");
        Class.forName("org.postgresql.Driver");
        String phase = args[3];
        try(var src=DriverManager.getConnection(args[0],args[1],System.getenv("OUTBOX_PASSWORD"));
            var pg=DriverManager.getConnection(args[2],"postgres",System.getenv("POSTGRES_PASSWORD"));
            var s=src.createStatement(); var t=pg.createStatement()) {
            if(phase.equals("ready")) return;
            src.setAutoCommit(false);
            pg.setAutoCommit(false);
            boolean install=phase.equals("install"), crash=phase.equals("crash");
            if(install){
                try(var r=s.executeQuery("SELECT version()")){
                    if(!r.next() || !r.getString(1).contains("V8.0.251217")) throw new AssertionError();
                }
                s.execute("CREATE TABLE ORDERS(ID BIGINT PRIMARY KEY,N BIGINT NOT NULL)");
                s.execute("INSERT INTO ORDERS VALUES(1,10)");
                s.execute(reader.subscribe());
                src.commit();
                t.execute("CREATE TABLE mirror(id bigint primary key,n bigint not null)");
                t.execute("CREATE TABLE receipt(identity_key text)");
                t.execute("CREATE TABLE history(seq bigint,op text,id bigint,n bigint,primary key(seq,op))");
            }
            if(crash){
                s.execute("INSERT INTO ORDERS VALUES(99,99)");
                src.rollback();
                s.execute("INSERT INTO ORDERS VALUES(2,20)");
                s.execute("UPDATE ORDERS SET N=11 WHERE ID=1");
                s.execute("UPDATE ORDERS SET ID=3,N=21 WHERE ID=2");
                s.execute("DELETE FROM ORDERS WHERE ID=1");
                src.commit();
            }
            var w=reader.read(src,100);
            src.rollback();
            if(install){
                if(!w.changes().isEmpty() || !w.snapshot().equals(Map.of(1L,10L))) throw new AssertionError(w);
                t.execute("INSERT INTO receipt VALUES('"+w.identity()+"')");
                for(var e:w.snapshot().entrySet()) t.execute("INSERT INTO mirror VALUES("+e.getKey()+","+e.getValue()+")");
                pg.commit();
                System.out.println("V8.0.251217 snapshot "+w.snapshot());
                return;
            }
            String id;
            try(var r=t.executeQuery("SELECT identity_key FROM receipt FOR UPDATE")){
                r.next(); id=r.getString(1);
            }
            var old=new ArrayList<OscarCdcWindow.Change>();
            try(var r=t.executeQuery("SELECT * FROM history ORDER BY seq,op")){
                while(r.next()) old.add(new OscarCdcWindow.Change(r.getLong(1),r.getString(2),r.getLong(3),r.getLong(4)));
            }
            var before=new TreeMap<Long,Long>();
            try(var r=t.executeQuery("SELECT id,n FROM mirror")){
                while(r.next()) before.put(r.getLong(1),r.getLong(2));
            }
            if(phase.equals("reject")){
                for(int i=0;i<3;i++){
                    try{
                        OscarCdcWindow.resume(w,i==0?"other":id,i==1?old.subList(0,3):i==2?old.subList(1,5):old,before);
                        throw new AssertionError();
                    }catch(SQLException expected){}
                }
                // OP_SEQ may be reserved before commit. The fence must wait until
                // both writers have completed, including the older transaction.
                try(var writer=DriverManager.getConnection(args[0],args[1],System.getenv("OUTBOX_PASSWORD"));
                    var a=writer.createStatement()){
                    writer.setAutoCommit(false);
                    a.execute("INSERT INTO ORDERS VALUES(4,40)");
                    s.execute("INSERT INTO ORDERS VALUES(5,50)");
                    src.commit();
                    var task=new java.util.concurrent.FutureTask<>(() -> reader.read(src,100));
                    Thread.startVirtualThread(task);
                    Thread.sleep(400);
                    boolean premature=task.isDone();
                    writer.commit();
                    var sealed=task.get(15,java.util.concurrent.TimeUnit.SECONDS);
                    src.rollback();
                    var added=OscarCdcWindow.resume(sealed,id,old,before);
                    if(premature || added.size()!=2 || added.getFirst().key()!=4 || added.getLast().key()!=5)
                        throw new AssertionError(sealed);
                    s.execute("UPDATE ORDERS SET ID=6 WHERE ID=3");
                    src.commit();
                    var missing=reader.read(src,100);
                    src.rollback();
                    try {
                        OscarCdcWindow.resume(missing,id,sealed.changes(),sealed.snapshot());
                        throw new AssertionError("Expected invisible key-only change");
                    } catch(SQLException expected) {
                        if(!"CDC reconciliation failed".equals(expected.getMessage())) throw expected;
                    }
                }
                System.out.println("Rejected changed identity, split pair and missing prefix. Fenced reverse commits 5 then 4. Rejected invisible PK-only mutation.");
                return;
            }
            var delta=OscarCdcWindow.resume(w,id,old,before);
            if(w.changes().size()!=5 || delta.size()!=(phase.equals("repeat")?0:5)) throw new AssertionError(w);
            for(var c:delta){
                int n=t.executeUpdate(switch(c.operation()){
                    case "I" -> "INSERT INTO mirror VALUES("+c.key()+","+c.value()+")";
                    case "U" -> "UPDATE mirror SET n="+c.value()+" WHERE id="+c.key();
                    case "D" -> "DELETE FROM mirror WHERE id="+c.key()+" AND n="+c.value();
                    default -> throw new AssertionError();
                });
                if(n!=1) throw new AssertionError(c);
                t.execute("INSERT INTO history VALUES("+c.sequence()+",'"+c.operation()+"',"+c.key()+","+c.value()+")");
                if(crash && c.operation().equals("D")){
                    System.out.println("Interrupted after D before paired I");
                    Runtime.getRuntime().halt(77);
                }
            }
            try(var r=t.executeQuery("SELECT * FROM mirror")){
                if(!w.snapshot().equals(Map.of(3L,21L)) || !r.next() || r.getLong(1)!=3 || r.getLong(2)!=21 || r.next())
                    throw new AssertionError(w);
            }
            pg.commit();
            System.out.println("applied="+delta.size()+" target="+w.snapshot()+" events="+w.changes());
        }
    }
}
