package io.github.rivomesh.oracle;

import io.github.rivomesh.api.JdbcPermissionReview;
import io.github.rivomesh.api.JdbcPermissionReview.Check;
import io.github.rivomesh.api.JdbcPermissionReview.State;
import io.github.rivomesh.api.JdbcWritePermissions.Destination;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** Catalog-only grant observations for one ordinary table in the connected Oracle PDB. */
final class OracleFlowGrants {
    private static final String ORDINARY_TABLE = """
            SELECT 1 FROM SYS.ALL_TABLES
             WHERE owner=? AND table_name=? AND temporary='N' AND nested='NO' AND secondary='N'
               AND iot_type IS NULL AND external='NO'
            """;
    private static final String POLICY = """
            SELECT 1 FROM SYS.ALL_POLICIES WHERE object_owner=? AND object_name=? AND enable='YES' AND ROWNUM=1
            """;
    private static final String GRANTEES = """
            AND grantee IN (
                SELECT SYS_CONTEXT('USERENV','SESSION_USER',128) FROM SYS.DUAL
                UNION ALL SELECT 'PUBLIC' FROM SYS.DUAL
                UNION ALL SELECT role FROM SYS.SESSION_ROLES)
            """;
    private static final String OBJECT_GRANTS = """
            SELECT privilege FROM SYS.ALL_TAB_PRIVS WHERE table_schema=? AND table_name=? AND type='TABLE'
              AND privilege IN ('READ','SELECT','FLASHBACK','INSERT','UPDATE','DELETE')
            """ + GRANTEES;
    private static final String COLUMN_GRANTS = """
            SELECT privilege, column_name FROM SYS.ALL_COL_PRIVS WHERE table_schema=? AND table_name=?
              AND privilege IN ('INSERT','UPDATE')
            """ + GRANTEES;

    private OracleFlowGrants() {}

    static String inspect(Connection db, String owner, String table, List<String> columns) throws SQLException {
        boolean source = columns == null;
        String sessionUser = supportedSessionUser(db);
        if (sessionUser == null
                || !exists(db, ORDINARY_TABLE, owner, table)
                || !exists(db, "SELECT 1 FROM SYS.ALL_USERS WHERE username=? AND oracle_maintained='N'", owner)
                || exists(db, "SELECT 1 FROM SYS.ALL_MVIEWS WHERE owner=? AND mview_name=?", owner, table)) {
            return "RELATION_MISSING_OR_UNSUPPORTED";
        }

        var projected = new HashSet<String>();
        if (!source) {
            for (var column : columns) projected.add(column);
            var writable = values(db, """
                    SELECT column_name FROM SYS.ALL_TAB_COLS
                     WHERE owner=? AND table_name=? AND hidden_column='NO' AND virtual_column='NO'
                    """, owner, table);
            if (projected.isEmpty() || !writable.containsAll(projected)) return "RELATION_MISSING_OR_UNSUPPORTED";
        }

        if (!owner.equals(sessionUser) && !granted(db, owner, table, projected, source)) return "RELATION_GRANTS_MISSING";
        return exists(db, POLICY, owner, table) ? "ROW_SECURITY_ENABLED" : "RELATION_GRANTS_OBSERVED";
    }

    private static boolean granted(Connection db, String owner, String table, Set<String> columns, boolean source) throws SQLException {
        var system = values(db, """
                SELECT privilege FROM SYS.SESSION_PRIVS
                 WHERE privilege IN ('READ ANY TABLE','SELECT ANY TABLE','FLASHBACK ANY TABLE',
                                     'INSERT ANY TABLE','UPDATE ANY TABLE','DELETE ANY TABLE')
                """);
        var object = values(db, OBJECT_GRANTS, owner, table);
        var insertable = new HashSet<String>();
        var updatable = new HashSet<String>();
        if (hasActions(source, columns, object, system, insertable, updatable)) return true;
        if (!source && !(has("INSERT", object, system) && has("UPDATE", object, system))) {
            try (var query = prepare(db, COLUMN_GRANTS, owner, table); var rows = query.executeQuery()) {
                while (rows.next()) {
                    var fields = rows.getString(1).equals("INSERT") ? insertable : updatable;
                    fields.add(rows.getString(2));
                }
            }
            if (hasActions(false, columns, object, system, insertable, updatable)) return true;
        }
        if (db.getMetaData().getDatabaseMajorVersion() < 23) return false;
        // Newer Oracle releases keep schema grants out of SESSION_PRIVS.
        system.addAll(values(db, "SELECT privilege FROM SYS.SESSION_SCHEMA_PRIVS WHERE schema=?", owner));
        return hasActions(source, columns, object, system, insertable, updatable);
    }

    private static boolean hasActions(boolean source, Set<String> columns, Set<String> object, Set<String> system,
                                      Set<String> insertable, Set<String> updatable) {
        boolean select = has("SELECT", object, system);
        if (source) return (select || has("READ", object, system)) && has("FLASHBACK", object, system);
        return select && has("DELETE", object, system)
                && (has("INSERT", object, system) || insertable.containsAll(columns))
                && (has("UPDATE", object, system) || updatable.containsAll(columns));
    }

    private static boolean has(String action, Set<String> object, Set<String> system) {
        return object.contains(action) || system.contains(action + " ANY TABLE");
    }

    private static String supportedSessionUser(Connection db) throws SQLException {
        // Linguistic catalog comparisons can merge distinct quoted identifiers.
        try (var query = prepare(db, """
                SELECT value, TO_NUMBER(SYS_CONTEXT('USERENV','CON_ID')), SYS_CONTEXT('USERENV','SESSION_USER',128)
                  FROM SYS.NLS_SESSION_PARAMETERS WHERE parameter='NLS_COMP'
                """); var row = query.executeQuery()) {
            return row.next() && "BINARY".equals(row.getString(1)) && row.getInt(2) > 2 ? row.getString(3) : null;
        }
    }

    private static boolean exists(Connection db, String sql, String... names) throws SQLException {
        try (var query = prepare(db, sql, names); var rows = query.executeQuery()) { return rows.next(); }
    }

    private static Set<String> values(Connection db, String sql, String... names) throws SQLException {
        var result = new HashSet<String>();
        try (var query = prepare(db, sql, names); var rows = query.executeQuery()) {
            while (rows.next()) result.add(rows.getString(1));
        }
        return result;
    }

    private static PreparedStatement prepare(Connection db, String sql, String... names) throws SQLException {
        var query = db.prepareStatement(sql);
        try {
            query.setQueryTimeout(1);
            for (int i = 0; i < names.length; i++) query.setString(i + 1, names[i]);
            return query;
        } catch (SQLException unavailable) {
            query.close();
            throw unavailable;
        }
    }
    static void source(Connection pdb, List<String> selected, JdbcPermissionReview review) {
        if (!review.available()) return;
        review.record(new Check(null, null, "CDC", State.NOT_ATTEMPTED, "ORACLE_LOGMINER_NOT_READ", "VERIFY_ORACLE_LOGMINER_AND_RESUME"));
        for (String object : selected) {
            if (!review.available()) return;
            int separator = object.indexOf('.');
            oracleTable(pdb, null, object.substring(0, separator), object.substring(separator + 1), null, review);
        }
    }

    static void destination(Connection pdb, Destination target, JdbcPermissionReview review) {
        if (!review.available()) return;
        review.record(new Check(target.target(), null, "TARGET_DDL", State.NOT_ATTEMPTED, "ORACLE_CREATE_NOT_ATTEMPTED", "REVIEW_SCHEMA_GRANTS"));
        if (!review.available()) return;
        review.record(new Check(target.target(), target.metadata(), "RECEIPT_DML", State.NOT_ATTEMPTED,
                "ORACLE_RECEIPTS_NOT_ATTEMPTED", "REVIEW_TARGET_DML"));
        for (var table : target.relations()) {
            if (!review.available()) return;
            oracleTable(pdb, target.target(), table.namespace(), table.table(), table.columns(), review);
        }
    }

    private static void oracleTable(Connection pdb, String target, String schema, String table, List<String> columns,
                                    JdbcPermissionReview review) {
        String name = schema + "." + table;
        String action = target == null ? "SOURCE_READ" : "TARGET_DML";
        try {
            String evidence = OracleFlowGrants.inspect(pdb, schema, table, columns);
            Check result = switch (evidence) {
                case "RELATION_GRANTS_OBSERVED" -> new Check(target, name, action, State.OBSERVED, evidence, null);
                case "RELATION_GRANTS_MISSING" -> new Check(target, name, action, State.BLOCKED, evidence,
                        target == null ? "REVIEW_ORACLE_SOURCE_FLASHBACK" : "REVIEW_TARGET_DML");
                case "ROW_SECURITY_ENABLED" -> new Check(target, name, action, State.UNCONFIRMED, evidence, "REVIEW_ROW_SECURITY");
                default -> new Check(target, name, action, State.UNCONFIRMED, evidence, "REVIEW_CATALOG");
            };
            review.record(result);
        } catch (SQLException inaccessible) {
            review.record(JdbcPermissionReview.catalogUnavailable(target, name, action));
        }
    }

}
