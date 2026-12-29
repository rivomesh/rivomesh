package io.github.rivomesh.h2.capture;

import java.sql.*;
import java.util.*;
import org.h2.api.Trigger;
import org.h2.engine.SessionLocal;
import org.h2.jdbc.JdbcConnection;

/** Server extension for H2 2.2.224. The reader still uses the transactional outbox wire format. */
public final class H2Capture implements Trigger {
    private static final String HEAD = "PUBLIC.RM_CDC_HEAD";
    private String table, log, placeholders;
    // Changes on server restart. Sequence numbers alone can repeat after reopening the database.
    private final String instance = UUID.randomUUID().toString();

    private static String logName(String table) throws SQLException {
        if (!table.matches("[A-Z][A-Z0-9_]{0,56}") || table.startsWith("RM_CDC_"))
            throw new SQLException("Invalid H2 source table");
        return "PUBLIC.\"rm_cdc_" + table + "\"";
    }

    private static int validate(Connection db, String table) throws SQLException {
        logName(table);
        if (!"2.2.224".equals(db.getMetaData().getDatabaseProductVersion().split(" ")[0]))
            throw new SQLException("Requires H2 2.2.224");
        try (var keys = db.getMetaData().getPrimaryKeys(null, "PUBLIC", table)) {
            if (!keys.next()) throw new SQLException("Primary key required");
        }
        try (var s = db.createStatement();
             var rs = s.executeQuery("SELECT * FROM PUBLIC.\"" + table + "\" WHERE FALSE")) {
            var m = rs.getMetaData();
            for (int i = 1; i <= m.getColumnCount(); i++) {
                if (m.getColumnName(i).toUpperCase(Locale.ROOT).startsWith("_RM_"))
                    throw new SQLException("Reserved column");
                switch (m.getColumnType(i)) {
                    case Types.INTEGER, Types.BIGINT, Types.VARCHAR, Types.BOOLEAN, Types.DECIMAL, Types.NUMERIC -> {}
                    default -> throw new SQLException("Unsupported capture type " + m.getColumnTypeName(i));
                }
            }
            return m.getColumnCount();
        }
    }

    /** One-time administrative action during a write freeze. Never replace an existing feed. */
    public static void install(Connection db, String table) throws SQLException {
        if (!db.getAutoCommit()) throw new SQLException("Use a dedicated autocommit connection");
        validate(db, table);
        String log = logName(table);
        try (var s = db.createStatement()) {
            s.execute("CREATE TABLE IF NOT EXISTS " + HEAD + "(table_name VARCHAR(64) PRIMARY KEY,"
                + "epoch VARCHAR(64) NOT NULL,last_seq BIGINT NOT NULL, rm_tx VARCHAR(80), rm_count INT NOT NULL)");
            try (var check = s.executeQuery("SELECT rm_tx,rm_count FROM " + HEAD + " WHERE table_name='" + table + "'")) {
                if (check.next()) throw new SQLException("Capture already registered");
            }
            s.execute("CREATE TABLE " + log + " AS SELECT CAST('' AS VARCHAR(64)) _rm_epoch,"
                + "CAST(0 AS BIGINT) _rm_seq,0 _rm_ordinal,CAST('' AS VARCHAR(2)) _rm_side,0 _rm_count,t.* "
                + "FROM PUBLIC.\"" + table + "\" t WHERE FALSE");
            s.execute("CREATE UNIQUE INDEX \"rm_cdc_" + table + "_id\" ON " + log
                + "(_rm_epoch,_rm_seq,_rm_ordinal,_rm_side)");
            s.execute("CREATE TRIGGER PUBLIC.\"rm_cdc_" + table + "\" AFTER INSERT, UPDATE, DELETE ON PUBLIC.\""
                + table + "\" FOR EACH ROW CALL '" + H2Capture.class.getName() + "'");
            s.executeUpdate("INSERT INTO " + HEAD + "(table_name,epoch,last_seq,rm_count) VALUES('"
                + table + "','" + UUID.randomUUID() + "',0,0)");
        }
    }

    @Override public void init(Connection db, String schema, String name, String table, boolean before, int type)
            throws SQLException {
        if (!"PUBLIC".equals(schema) || before || type != (INSERT | UPDATE | DELETE))
            throw new SQLException("Unexpected trigger binding");
        this.table = table;
        log = logName(table);
        placeholders = String.join(",", Collections.nCopies(validate(db, table) + 5, "?"));
    }

    @Override public void fire(Connection db, Object[] oldRow, Object[] newRow) throws SQLException {
        var session = (SessionLocal) db.unwrap(JdbcConnection.class).getSession();
        String tx = instance + "/" + session.getTransaction().getSequenceNum();
        // Serialize writers per source table. Head, row images and ordinals roll back together.
        try (var lock = db.prepareStatement("SELECT epoch,last_seq,rm_tx,rm_count FROM " + HEAD
                + " WHERE table_name=? FOR UPDATE")) {
            lock.setString(1, table);
            try (var rs = lock.executeQuery()) {
                if (!rs.next()) throw new SQLException("Missing capture head");
                String epoch = rs.getString(1);
                boolean same = tx.equals(rs.getString(3));
                long seq = Math.addExact(rs.getLong(2), same ? 0 : 1);
                int count = same ? Math.incrementExact(rs.getInt(4)) : 1;
                try (var head = db.prepareStatement("UPDATE " + HEAD
                        + " SET last_seq=?,rm_tx=?,rm_count=? WHERE table_name=?")) {
                    head.setLong(1, seq);
                    head.setString(2, tx);
                    head.setInt(3, count);
                    head.setString(4, table);
                    if (head.executeUpdate() != 1) throw new SQLException("Lost capture head");
                }
                if (same) try (var update = db.prepareStatement("UPDATE " + log
                        + " SET _rm_count=? WHERE _rm_epoch=? AND _rm_seq=?")) {
                    update.setInt(1, count);
                    update.setString(2, epoch);
                    update.setLong(3, seq);
                    update.executeUpdate();
                }
                if (oldRow != null) image(db, epoch, seq, count, newRow == null ? "D" : "U0", oldRow);
                if (newRow != null) image(db, epoch, seq, count, oldRow == null ? "I" : "U1", newRow);
            }
        }
    }

    private void image(Connection db, String epoch, long seq, int count, String side, Object[] row) throws SQLException {
        try (var insert = db.prepareStatement("INSERT INTO " + log + " VALUES(" + placeholders + ")")) {
            insert.setString(1, epoch);
            insert.setLong(2, seq);
            insert.setInt(3, count);
            insert.setString(4, side);
            insert.setInt(5, count);
            for (int i = 0; i < row.length; i++) insert.setObject(i + 6, row[i]);
            insert.executeUpdate();
        }
    }

    public static void main(String[] args) throws SQLException {
        if (args.length != 3 || !args[0].matches("jdbc:h2:tcp://[^;]+"))
            throw new IllegalArgumentException("Expected H2 TCP URL, username, PUBLIC table");
        try (var db = DriverManager.getConnection(args[0], args[1], Objects.requireNonNull(System.getenv("H2_PASSWORD")))) {
            install(db, args[2]);
        }
    }
}
