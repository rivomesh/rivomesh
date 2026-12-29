import io.github.rivomesh.fidelity.*;
import java.sql.*;
import java.util.List;

/** Separate journal and destination files. Phases run in independent JVMs. */
class Reopen extends Pairs {
    public static void main(String[] args)throws Exception{
        String base="jdbc:h2:file:"+args[0]+"/";
        try(var log=DriverManager.getConnection(base+"journal");
            var db=DriverManager.getConnection(base+"business;DATABASE_TO_LOWER=TRUE");
            var l=log.createStatement();var q=db.createStatement()){
            String phase=args[1];
            if(phase.equals("journal")){
                q.execute("CREATE TABLE dst(id integer primary key,tz timestamp(6) with time zone)");
                l.execute("CREATE TABLE events(seq bigint primary key,id integer,tz varchar,acked boolean)");
                l.execute("INSERT INTO events VALUES (1,1,'2026-12-29T01:02:03.123456+05:30',false)");
                System.out.println("CUT after journal");
                return;
            }
            var p=new H2Rows();
            var d=SqlMatrix.describe(db,"dst",p,"H2","SINGLE","");
            var codec=p.plan(SqlMatrix.OUT,NativeRows.Mode.INCREMENTAL,d,d,p,d.root().children(),true);
            db.setAutoCommit(false);
            try(var r=l.executeQuery("SELECT * FROM events WHERE NOT acked");
                var probe=db.prepareStatement("SELECT * FROM dst WHERE id=1");
                var change=db.prepareStatement("INSERT INTO dst VALUES(?,?)")){
                if(!phase.equals("verify")){
                    assert r.next() && r.getLong(1)==1;
                    var values=List.of(r.getString(2),r.getString(3));
                    codec.bind(change,values,1);
                    boolean applied=codec.apply(probe,change,null,values);
                    assert applied==phase.equals("commit");
                    db.commit();
                    if(applied){System.out.println("CUT after commit before receipt");return;}
                }else assert !r.next();
            }
            if(phase.equals("resume"))assert l.executeUpdate("UPDATE events SET acked=true WHERE seq=1 AND NOT acked")==1;
            try(var result=q.executeQuery("SELECT * FROM dst")){
                assert result.next() && result.getInt(1)==1;
                assert result.getObject(2,java.time.OffsetDateTime.class).toString().equals("2026-12-29T01:02:03.123456+05:30");
                assert !result.next();
            }
            System.out.println("PASS "+phase+" one committed row and one receipt");
        }
    }
}
