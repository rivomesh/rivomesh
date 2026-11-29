package io.github.rivomesh.cdc;

import io.github.rivomesh.JdbcConnections;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** Test the static DDL commit mode on a disposable native DM8 server. */
public final class DmDdlModeNative {
    private static final String SCHEMA = "DM_LAYOUT_DIAG";
    private static final String A = "DmCaseA";
    private static final String UPPER = "DMCASEA";
    private static final String B = "DmCaseB";
    private static final String NEW_A = "DmRenamedA";
    private static final String NEW_B = "DmRenamedB";

    public static void main(String[] args) throws Exception {
        if (args.length != 1) throw new IllegalArgumentException("Expected set-file or probe");
        if ("set-file".equals(args[0])) {
            try (var db = connect(); var set = db.prepareCall("{call SP_SET_PARA_VALUE(?, ?, ?)}")) {
                set.setInt(1, 2);
                set.setString(2, "DDL_AUTO_COMMIT");
                set.setInt(3, 0);
                set.setQueryTimeout(10);
                set.execute();
            }
            return;
        }
        if (!"probe".equals(args[0])) throw new IllegalArgumentException("Expected probe");
        Map<String,String> profile;
        try (var db = connect(); var sql = db.createStatement()) {
            profile = DmProfile.check(db);
            sql.setQueryTimeout(5);
            try (var current = sql.executeQuery("SELECT PARA_VALUE,PARA_TYPE FROM V$DM_INI WHERE PARA_NAME='DDL_AUTO_COMMIT'")) {
                require(current.next() && "0".equals(current.getString(1)) && "IN FILE".equals(current.getString(2)),
                        "Disposable instance must be restarted with static DDL mode zero");
            }
            sql.execute("CREATE TABLE " + SCHEMA + ".ROLLBACK_MARKER (ID INT PRIMARY KEY)");
            for (String table : List.of(A, UPPER, B))
                sql.execute("CREATE TABLE " + table(table) + " (ID INT PRIMARY KEY)");
        }
        var baseline = names();
        require(baseline.size() == 3 && !baseline.get(A).equals(baseline.get(UPPER)), "Quoted and folded names must stay distinct");
        try (var db = connect(); var sql = db.createStatement()) {
            db.setAutoCommit(false);
            sql.setQueryTimeout(5);
            sql.execute("INSERT INTO " + SCHEMA + ".ROLLBACK_MARKER VALUES(10)");
            sql.execute(rename(A, NEW_A));
            db.rollback();
        }
        var single = names();
        require(single.equals(baseline), "One direct rename must roll back with original object ID");
        int marker;
        try (var db = connect(); var sql = db.createStatement();
             var rows = sql.executeQuery("SELECT COUNT(*) FROM " + SCHEMA + ".ROLLBACK_MARKER WHERE ID=10")) {
            require(rows.next(), "Expected native marker count");
            marker = rows.getInt(1);
        }
        require(marker == 1, "Preceding DML remains implicitly committed when DDL mode is zero");

        try (var db = connect(); var sql = db.createStatement()) {
            db.setAutoCommit(false);
            sql.setQueryTimeout(5);
            sql.execute(rename(A, NEW_A));
            sql.execute(rename(B, NEW_B));
            db.rollback();
        }
        var consecutive = names();
        boolean firstPersisted = baseline.get(A).equals(consecutive.get(NEW_A)) && !consecutive.containsKey(A);
        require(consecutive.get(UPPER).equals(baseline.get(UPPER))
                && consecutive.get(B).equals(baseline.get(B)) && !consecutive.containsKey(NEW_B),
                "Quoted uppercase neighbor or final rename changed after rollback");
        System.out.println(Codec.encode(Map.of("profile", profile, "ddlAutoCommit", 0, "baseline", baseline,
                "singleRollback", single, "precedingDmlCommitted", marker == 1,
                "twoRenamesThenRollback", consecutive, "firstRenamePersisted", firstPersisted)));
    }

    private static Map<String, Long> names() throws SQLException {
        var found = new TreeMap<String, Long>();
        try (var db = connect(); var sql = db.prepareStatement("SELECT OBJECT_NAME,OBJECT_ID FROM DBA_OBJECTS "
                + "WHERE OWNER=? AND OBJECT_TYPE='TABLE' AND OBJECT_NAME IN (?,?,?,?,?)")) {
            sql.setString(1, SCHEMA);
            int index = 2;
            for (String name : List.of(A, UPPER, B, NEW_A, NEW_B)) sql.setString(index++, name);
            sql.setQueryTimeout(5);
            try (var rows = sql.executeQuery()) {
                while (rows.next()) found.put(rows.getString(1), rows.getLong(2));
            }
        }
        return found;
    }

    private static String table(String name) {
        return SCHEMA + ".\"" + name + "\"";
    }

    private static String rename(String oldName, String newName) {
        return "ALTER TABLE " + table(oldName) + " RENAME TO \"" + newName + "\"";
    }

    private static Connection connect() throws SQLException {
        return JdbcConnections.open("dm.jdbc.driver.DmDriver", System.getenv("DM_LAYOUT_URL"),
                "SYSDBA", System.getenv("DM_LAYOUT_PASSWORD"));
    }

    private static void require(boolean passed, String reason) {
        if (!passed) throw new AssertionError(reason);
    }
}
