import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.*;
import java.nio.file.Path;
import java.sql.*;
import java.util.List;
import java.util.Properties;

/** Test receiver. A process exit before commit must discard both the row changes and cursor. */
class Db2Receipt {
    private static void apply(Connection db, String sql, List<Cell> values) throws SQLException {
        try (var p = db.prepareStatement(sql)) {
            p.setInt(1, Integer.parseInt(values.get(0).value));
            p.setInt(2, Integer.parseInt(values.get(1).value));
            if (p.executeUpdate()!=1) throw new AssertionError("unexpected before image");
        }
    }

    public static void main(String[] args) throws Exception {
        var feed = Db2Range.open(Path.of(args[0]),3,7);
        var props = new Properties();
        props.setProperty("user","postgres");
        props.setProperty("password",System.getenv("POSTGRES_PASSWORD"));
        try (var db = new org.postgresql.Driver().connect("jdbc:postgresql://127.0.0.1:"+args[1]+"/postgres",props)) {
            db.setAutoCommit(false);
            SourcePosition saved;
            try (var query = db.createStatement();
                 var r = query.executeQuery("select cursor_json from receipt order by seq desc limit 1")) {
                saved = r.next() ? Codec.decode(r.getString(1), SourcePosition.class) : null;
            }
            feed.read(saved, tx -> {
                for (var change : tx.changes) {
                    if (change.before!=null) apply(db,"delete from events where id=? and note=?",change.before);
                    if (change.after!=null) apply(db,"insert into events values(?,?)",change.after);
                }
                try (var p=db.prepareStatement("insert into receipt(tx,cursor_json) values(?,?)")) {
                    p.setString(1,tx.id);
                    p.setString(2,Codec.encode(tx.position));
                    p.executeUpdate();
                }
                if (args[2].equals("crash") && tx.changes.size()==2) Runtime.getRuntime().halt(73);
                db.commit();
            });
        }
    }
}
