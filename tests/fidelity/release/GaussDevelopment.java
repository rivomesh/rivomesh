import io.github.rivomesh.GaussFrames;
import io.github.rivomesh.api.FidelityProvider.Grade;
import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.fidelity.NativeRows;
import java.sql.*;
import java.util.*;

/** Development replay using synthetic slot frames and a fixture journal. No release receipts are emitted. */
class GaussDevelopment extends VendorRows {
    static String tuple(Connection db) throws SQLException {
        String[] types = {"integer","numeric","nvarchar2","clob","bytea","text[]","jsonb","timestamp with time zone"};
        try (var q = db.createStatement();
             var r = q.executeQuery("SELECT id,n,v,large_text,rawval,a::text,j::text,t::text FROM fd_origin")) {
            assert r.next();
            var tuple = new StringJoiner(" ");
            for (int i=1; i<=types.length; i++) {
                var text = r.getString(i);
                tuple.add(r.getMetaData().getColumnLabel(i)+"["+types[i-1]+"]:"+
                        (text==null ? "null" : "'"+text.replace("'","''")+"'"));
            }
            assert !r.next();
            return tuple.toString();
        }
    }

    static List<String> values(List<Cell> cells) {
        var result = new ArrayList<>(cells.stream().map(c -> c.value).toList());
        // JDBC PG_TEXT represents the canonical UTC instant with an explicit offset.
        result.set(7,result.get(7)+"+00");
        return result;
    }

    public static void main(String[] a) throws Exception {
        boolean same = a[3].equals("GAUSSDB");
        String phase = a[7], dialect = same ? "B" : "PG";
        var props = new Properties();
        props.put("user",a[1]);
        props.put("password",System.getenv("FD_PASSWORD"));
        var driver = (Driver)Class.forName(a[2]).getConstructor().newInstance();
        var src = providers.get("GAUSSDB");
        var dst = providers.get(a[3]);
        try (var c = driver.connect(a[0],props);
             var d = (same ? driver : new org.postgresql.Driver()).connect(a[4],props);
             var log = DriverManager.getConnection("jdbc:h2:file:"+a[8]+";WRITE_DELAY=0");
             var l = log.createStatement(); var q = c.createStatement(); var w = d.createStatement()) {
            boolean first = phase.equals("journal");
            if (first) {
                q.execute("CREATE SCHEMA fdsample");
                w.execute("CREATE SCHEMA fdmirror");
                l.execute("CREATE TABLE events(id INT PRIMARY KEY,frame CLOB,acked BOOLEAN)");
            }
            q.execute("SET search_path TO fdsample");
            w.execute("SET search_path TO fdmirror");
            q.execute("SET TIME ZONE 'UTC'");
            w.execute("SET TIME ZONE 'UTC'");
            q.execute("SET bytea_output TO 'hex'");
            c.setAutoCommit(false);
            d.setAutoCommit(false);
            if (first) {
                q.execute("CREATE TABLE fd_origin("+a[5]+")");
                w.execute("CREATE TABLE fd_dest("+(same ? a[5] : a[5].replace("nvarchar2","varchar").replace("clob","text"))+")");
                q.execute("INSERT INTO fd_origin VALUES(1,"+a[6]+")");
                c.commit();
                d.commit();
            }
            var from = shape(c,src,dialect,"fd_origin");
            var to = shape(d,dst,dialect,"fd_dest");
            var codec = src.plan("LOGICAL_REPLICATION",NativeRows.Mode.BOTH,from,to,dst,from.root().children(),same);
            assert codec.grade()==(same ? Grade.EXACT : Grade.LOSSLESS);
            String prefix = "table fdsample.fd_origin ";
            if (first) {
                var initial = row(c,codec,"fd_origin",1);
                apply(d,codec,to,"fd_dest",null,initial);
                var old = tuple(c);
                q.execute("UPDATE fd_origin SET n=-0.000001,v=NULL WHERE id=1");
                c.commit();
                String frame = prefix+"UPDATE: old-key: "+old+" new-tuple: "+tuple(c);
                try (var save = log.prepareStatement("INSERT INTO events VALUES (1,?,false)")) {
                    save.setString(1,frame);
                    assert save.executeUpdate()==1;
                }
                log.close();
                System.out.println("CUT persisted update before apply");
                Runtime.getRuntime().halt(81);
            }
            try (var event = l.executeQuery("SELECT frame,acked FROM events WHERE id=1")) {
                assert event.next();
                if (phase.equals("verify")) {
                    assert event.getBoolean(2) && raw(c,"fd_origin").isEmpty() && raw(d,"fd_dest").isEmpty();
                    System.out.println("PASS "+a[3]+" durable receipt and empty tables after delete");
                    return;
                }
                assert !event.getBoolean(2);
                var update = GaussFrames.decode(c,same,"21",event.getString(1));
                var before = values(update.before);
                var after = values(update.after);
                assert after.equals(row(c,codec,"fd_origin",1));
                boolean commit = phase.equals("commit");
                try (var probe = d.prepareStatement("SELECT "+codec.selectList()+" FROM fd_dest WHERE id=1");
                     var change = d.prepareStatement("UPDATE fd_dest SET id=?,n=?,v=?,large_text=?,rawval=?,a=?,j=?,t=? WHERE id=1")) {
                    codec.bind(change,after,1);
                    assert codec.apply(probe,change,before,after)==commit;
                    d.commit();
                }
                if (commit) {
                    System.out.println("CUT committed update before receipt");
                    Runtime.getRuntime().halt(82);
                }
                assert phase.equals("resume");
                try (var r = w.executeQuery("SELECT n,v,length(large_text),encode(rawval,'hex'),a[1],a[2],j->>'k',t::text FROM fd_dest")) {
                    assert r.next();
                    var actual = new ArrayList<String>();
                    for (int i=1;i<=8;i++) actual.add(r.getString(i));
                    System.out.println("READBACK "+actual);
                    assert new java.math.BigDecimal("-0.000001").equals(r.getBigDecimal(1));
                    assert r.getString(2)==null;
                    assert r.getInt(3)==70000;
                    assert "ff00".equalsIgnoreCase(r.getString(4));
                    assert "a".equals(r.getString(5)) && r.getString(6)==null;
                    assert "1".equals(r.getString(7));
                    assert "2026-12-28 19:32:03.123456+00".equals(r.getString(8));
                    assert !r.next();
                }
                try (var ack = log.createStatement()) {
                    assert ack.executeUpdate("UPDATE events SET acked=true WHERE id=1 AND NOT acked")==1;
                }
                var delete = GaussFrames.decode(c,same,"22",prefix+"DELETE: old-key: "+tuple(c));
                assert values(delete.before).equals(after);
                q.execute("DELETE FROM fd_origin");
                c.commit();
                apply(d,codec,to,"fd_dest",after,null);
            }
            System.out.println("PASS "+a[3]+" "+codec.grade()+" update replay skipped, readback and delete");
        }
    }
}
