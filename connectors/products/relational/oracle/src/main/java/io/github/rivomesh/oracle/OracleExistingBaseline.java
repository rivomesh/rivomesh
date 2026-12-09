package io.github.rivomesh.oracle;

import io.github.rivomesh.SyncFailure;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.Set;

/** A write-fenced comparison of preloaded Oracle PDB tables and their baseline receipts. */
final class OracleExistingBaseline {
    private OracleExistingBaseline() {}

    static void requireServer(Connection connection) throws SQLException, SyncFailure {
        if (connection.getMetaData().getDatabaseMajorVersion() != 23)
            throw new IllegalStateException("ORACLE_BASELINE_VERSION_UNQUALIFIED");
        try (var query = connection.createStatement()) {
            query.setQueryTimeout(5);
            try (var rows = query.executeQuery("""
                    SELECT status FROM LBACSYS.DBA_OLS_STATUS WHERE name='OLS_ENABLE_STATUS'
                    """)) {
                if (!rows.next() || !"FALSE".equals(rows.getString(1)) || rows.next())
                    throw new IllegalStateException("ORACLE_BASELINE_ROW_POLICY_UNQUALIFIED");
            }
        } catch (SQLException unavailable) {
            throw catalogFailure(unavailable);
        }
    }

    static void lockTable(Connection connection, String qualifiedTable) throws SQLException, SyncFailure {
        if (connection.getAutoCommit()) throw new IllegalStateException("ORACLE_BASELINE_TRANSACTION_REQUIRED");
        try (var statement = connection.createStatement()) {
            statement.setQueryTimeout(10);
            statement.execute("LOCK TABLE " + qualifiedTable + " IN EXCLUSIVE MODE NOWAIT");
        } catch (SQLException busy) {
            if (busy.getErrorCode() == 54)
                throw refusal("ORACLE_BASELINE_TABLE_BUSY", true, busy);
            if (busy.getErrorCode() == 41900 || busy.getErrorCode() == 1031)
                throw refusal("ORACLE_BASELINE_LOCK_GRANT_REQUIRED", false, busy);
            throw busy;
        }
    }

    static void requirePlainTable(Connection connection, String schema, String table) throws SQLException, SyncFailure {
        try {
            if (!found(connection, """
                    SELECT 1 FROM SYS.ALL_TABLES WHERE owner=? AND table_name=? AND temporary='N' AND partitioned='NO'
                        AND iot_type IS NULL AND cluster_name IS NULL AND nested='NO' AND secondary='N'
                    """, schema, table) || found(connection, """
                    SELECT 1 FROM SYS.ALL_EXTERNAL_TABLES WHERE owner=? AND table_name=?
                    """, schema, table)) throw unsupported();
            if (found(connection, "SELECT 1 FROM SYS.DBA_POLICIES WHERE object_owner=? AND object_name=?", schema, table)
                    || found(connection, "SELECT 1 FROM SYS.DBA_XS_APPLIED_POLICIES WHERE \"SCHEMA\"=? AND \"OBJECT\"=?", schema, table)
                    || found(connection, "SELECT 1 FROM SYS.REDACTION_POLICIES WHERE object_owner=? AND object_name=?", schema, table))
                throw new IllegalStateException("ORACLE_BASELINE_ROW_POLICY_UNQUALIFIED");
            if (found(connection, "SELECT 1 FROM SYS.DBA_TRIGGERS WHERE table_owner=? AND table_name=?", schema, table))
                throw new IllegalStateException("TARGET_TRIGGERS_REQUIRE_PLAN");
            var primary = primaryKey(connection, schema, table, notNullChecks(connection, schema, table));
            // The owner can lack SELECT on a referencing table in a different schema.
            if (found(connection, """
                    SELECT 1 FROM SYS.DBA_CONSTRAINTS WHERE r_owner=? AND r_constraint_name=? AND constraint_type='R'
                    """, schema, primary.constraint)) throw new IllegalStateException("TARGET_FOREIGN_KEYS_REQUIRE_PLAN");
            checkIndexes(connection, schema, table, primary.index);
        } catch (SQLException unavailable) {
            throw catalogFailure(unavailable);
        }
    }

    private static Set<String> notNullChecks(Connection connection, String schema, String table) throws SQLException {
        var checks = new HashSet<String>();
        try (var query = prepare(connection, """
                SELECT column_name,nullable,hidden_column,virtual_column,identity_column,default_length
                    FROM SYS.ALL_TAB_COLS WHERE owner=? AND table_name=?
                """, schema, table); var rows = query.executeQuery()) {
            while (rows.next()) {
                if ("YES".equals(rows.getString(3)) || "YES".equals(rows.getString(4))
                        || "YES".equals(rows.getString(5)) || rows.getLong(6)>0) throw unsupported();
                if ("N".equals(rows.getString(2)))
                    checks.add("\"" + rows.getString(1).replace("\"","\"\"") + "\" IS NOT NULL");
            }
        }
        return checks;
    }

    private record Index(String owner, String name) {}
    private record PrimaryKey(String constraint, Index index) {}

    private static PrimaryKey primaryKey(Connection connection, String schema, String table, Set<String> notNullChecks) throws SQLException {
        PrimaryKey primary = null;
        try (var query = prepare(connection, """
                SELECT constraint_type,status,validated,deferrable,generated,search_condition_vc,index_owner,index_name,constraint_name
                    FROM SYS.DBA_CONSTRAINTS WHERE owner=? AND table_name=?
                """, schema, table); var rows = query.executeQuery()) {
            while (rows.next()) {
                String kind=rows.getString(1);
                if ("R".equals(kind)) throw new IllegalStateException("TARGET_FOREIGN_KEYS_REQUIRE_PLAN");
                if (!"ENABLED".equals(rows.getString(2)) || !"VALIDATED".equals(rows.getString(3))
                        || !"NOT DEFERRABLE".equals(rows.getString(4))) throw unsupported();
                if ("P".equals(kind) && primary == null)
                    primary = new PrimaryKey(rows.getString(9), new Index(rows.getString(7), rows.getString(8)));
                else if (!"C".equals(kind) || !"GENERATED NAME".equals(rows.getString(5))
                        || !notNullChecks.contains(rows.getString(6))) throw unsupported();
            }
        }
        if (primary == null || primary.constraint == null || primary.index.owner == null || primary.index.name == null) throw unsupported();
        return primary;
    }

    private static void checkIndexes(Connection connection, String schema, String table, Index primary) throws SQLException {
        boolean seenPrimary = false;
        try (var query = prepare(connection, """
                SELECT owner,index_name,index_type,status,uniqueness FROM SYS.ALL_INDEXES WHERE table_owner=? AND table_name=?
                """, schema, table); var rows = query.executeQuery()) {
            while (rows.next()) {
                if ("LOB".equals(rows.getString(3))) continue;
                boolean isPrimary = primary.equals(new Index(rows.getString(1), rows.getString(2)));
                if (!"NORMAL".equals(rows.getString(3)) || !"VALID".equals(rows.getString(4))
                        || !isPrimary && "UNIQUE".equals(rows.getString(5))) throw unsupported();
                seenPrimary |= isPrimary;
            }
        }
        if (!seenPrimary) throw unsupported();
    }

    private static boolean found(Connection connection, String sql, String schema, String table) throws SQLException {
        try (var query = prepare(connection, sql, schema, table); var rows = query.executeQuery()) { return rows.next(); }
    }

    private static PreparedStatement prepare(Connection connection, String sql, String schema, String table) throws SQLException {
        var query = connection.prepareStatement(sql);
        try {
            query.setString(1, schema);
            query.setString(2, table);
            query.setQueryTimeout(15);
            return query;
        } catch (SQLException failure) {
            try { query.close(); } catch (SQLException closing) { failure.addSuppressed(closing); }
            throw failure;
        }
    }

    private static IllegalStateException unsupported() {
        return new IllegalStateException("TARGET_BASELINE_UNSUPPORTED_TABLE");
    }

    private static SQLException catalogFailure(SQLException failure) throws SyncFailure {
        if (failure.getErrorCode() == 942 || failure.getErrorCode() == 1031)
            throw refusal("ORACLE_BASELINE_CATALOG_GRANTS_REQUIRED", false, failure);
        return failure;
    }

    private static SyncFailure refusal(String code, boolean retryable, SQLException failure) {
        return new SyncFailure(code, "TARGET_PREPARE", retryable, code, failure, null, 0, null);
    }
}
