import java.sql.*;
import java.util.*;

/**
 * Single-table Oscar CREATE CDC reader. Requires retained feed, exclusive DDL ownership
 * and short, fenced windows. OP_SEQ is allocated before commit, not a commit cursor.
 * Checkpoints apply to complete windows only. No transaction IDs are synthesized.
 */
public final class OscarCdcWindow {
    public record Change(long sequence, String operation, long key, long value) {}
    public record Window(String identity, List<Change> changes, Map<Long,Long> snapshot) {}
    private final String schema, table, feed, key, value;

    public OscarCdcWindow(String schema, String table, String feed, String key, String value) {
        for (String name : List.of(schema,table,feed,key,value))
            if (!name.matches("[A-Z][A-Z0-9_]{0,55}")) throw new IllegalArgumentException("Identifier");
        if (table.equals(feed) || key.equals(value)) throw new IllegalArgumentException("Duplicate name");
        this.schema = schema;
        this.table = table;
        this.feed = feed;
        this.key = key;
        this.value = value;
    }

    public String subscribe() {
        return "CREATE CDC "+feed+" ON "+schema+"."+table+" ("+value+") BY PRIMARY KEY";
    }

    private String identity(Statement s) throws SQLException {
        String query = """
            SELECT S.OID,C.OID FROM SYS_CDC D
            JOIN SYS_CLASS S ON D.CDCSOURCEID=S.OID JOIN SYS_CLASS C ON D.CDCCHANGEID=C.OID
            JOIN SYS_NAMESPACE NS ON NS.OID=S.RELNAMESPACE
            WHERE S.RELNAME='%s' AND C.RELNAME='%s' AND NS.NSPNAME='%s'
            AND S.RELNAMESPACE=C.RELNAMESPACE AND D.CDCBYPRIMKEY=TRUE
            """.formatted(table,feed,schema);
        try (var rs = s.executeQuery(query)) {
            if (!rs.next()) throw new SQLException("Missing primary key subscription");
            String id = schema+"."+table+"."+feed+":"+rs.getString(1)+":"+rs.getString(2);
            if (rs.next()) throw new SQLException("Ambiguous subscription");
            return id;
        }
    }

    private static long integer(ResultSet rows, int index) throws SQLException {
        int type = rows.getMetaData().getColumnType(index);
        if (type != Types.INTEGER && type != Types.BIGINT) throw new SQLException("Unsupported numeric type");
        long n = rows.getLong(index);
        if (rows.wasNull()) throw new SQLException("Missing value");
        return n;
    }

    public Window read(Connection db, int limit) throws SQLException {
        if (db.getAutoCommit() || db.getTransactionIsolation()!=Connection.TRANSACTION_READ_COMMITTED || limit<1)
            throw new SQLException("Use a dedicated READ COMMITTED transaction");
        String source = schema+"."+table;
        try (var s = db.createStatement()) {
            s.execute("LOCK TABLE "+source+" IN SHARE MODE");
            String id = identity(s);
            var changes = new ArrayList<Change>();
            var snapshot = new TreeMap<Long,Long>();
            s.setMaxRows(Math.addExact(limit,1));
            try (var r = s.executeQuery("SELECT OP_SEQ,OPTYPE,"+key+","+value+",HAS_BLOB,OP_ERROR FROM "+
                    schema+"."+feed+" ORDER BY OP_SEQ,OPTYPE")) {
                while (r.next()) {
                    var event = new Change(integer(r,1),r.getString(2).trim(),integer(r,3),integer(r,4));
                    if (changes.size() == limit || event.sequence <= 0 || !Set.of("I","U","D").contains(event.operation)
                            || !"N".equals(r.getString(5)) || (r.getString(6)!=null && !r.getString(6).isBlank()))
                        throw new SQLException("Unsupported CDC record or window overflow");
                    if (!changes.isEmpty()) {
                        var prev = changes.getLast();
                        if (event.sequence < prev.sequence || (event.sequence == prev.sequence &&
                                !(prev.operation.equals("D") && event.operation.equals("I") && prev.key != event.key)))
                            throw new SQLException("Ambiguous OP_SEQ");
                    }
                    changes.add(event);
                }
            }
            try (var r = s.executeQuery("SELECT "+key+","+value+" FROM "+source)) {
                while (r.next())
                    if (snapshot.size()==limit || snapshot.put(integer(r,1),integer(r,2))!=null)
                        throw new SQLException("Snapshot overflow or duplicate key");
            }
            return new Window(id,List.copyOf(changes),Map.copyOf(snapshot));
        }
    }

    public static List<Change> resume(Window window, String identity, List<Change> acknowledged,
                                      Map<Long,Long> previous) throws SQLException {
        int n = acknowledged.size();
        var rows = window.changes;
        if (!window.identity.equals(identity) || n>rows.size() || !rows.subList(0,n).equals(acknowledged)
                || (n>0 && n<rows.size() && rows.get(n-1).sequence == rows.get(n).sequence))
            throw new SQLException("Changed subscription, incomplete history or split checkpoint");
        // An Oscar PK-only update can be invisible when the subscribed value does
        // not change. Never acknowledge a delta that cannot explain the fenced image.
        var delta = rows.subList(n,rows.size());
        var current = new HashMap<>(previous);
        for (var row : delta) {
            boolean ok = switch (row.operation) {
                case "I" -> current.putIfAbsent(row.key,row.value) == null;
                case "U" -> current.replace(row.key,row.value) != null;
                case "D" -> current.remove(row.key,row.value);
                default -> false;
            };
            if (!ok) throw new SQLException("Inconsistent change history");
        }
        if (!current.equals(window.snapshot)) throw new SQLException("CDC reconciliation failed");
        return delta;
    }
}
