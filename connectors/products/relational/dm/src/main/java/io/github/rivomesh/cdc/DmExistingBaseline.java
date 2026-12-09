package io.github.rivomesh.cdc;

import io.github.rivomesh.SyncFailure;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/** Initial comparison of preloaded native DM tables under a write fence. */
final class DmExistingBaseline {
    private DmExistingBaseline() {}

    static void requireServer(Connection connection) throws SQLException, SyncFailure {
        if (!"8.1.4.80".equals(connection.getMetaData().getDatabaseProductVersion()))
            throw new IllegalStateException("DM_BASELINE_PROFILE_UNQUALIFIED");
        try (var query = connection.createStatement()) {
            query.setQueryTimeout(5);
            try (var rows = query.executeQuery("SELECT SERVER_SERIES FROM SYS.V$LICENSE")) {
                if (!rows.next() || !Set.of("D", "E", "P", "S").contains(String.valueOf(rows.getString(1))) || rows.next())
                    throw new IllegalStateException("DM_BASELINE_PROFILE_UNQUALIFIED");
            }
            try (var rows = query.executeQuery("SELECT MODE$,STATUS$,DSC_ROLE FROM SYS.V$INSTANCE")) {
                if (!rows.next() || !"NORMAL".equals(rows.getString(1)) || !"OPEN".equals(rows.getString(2))
                        || rows.getString(3) != null || rows.next())
                    throw new IllegalStateException("DM_BASELINE_PROFILE_UNQUALIFIED");
            }
            Map<String, String> flags = new HashMap<>();
            try (var rows = query.executeQuery("""
                    SELECT PARA_NAME,PARA_VALUE FROM SYS.V$DM_INI
                        WHERE PARA_NAME IN ('SECUR_FLAG','ENABLE_RLS','MPP_INI','DPC_MODE')
                    """)) {
                while (rows.next()) flags.put(rows.getString(1), rows.getString(2));
            }
            if (!"2".equals(flags.get("SECUR_FLAG")) || !"0".equals(flags.get("ENABLE_RLS")))
                throw new IllegalStateException("DM_BASELINE_ROW_POLICY_UNQUALIFIED");
            if (!"0".equals(flags.get("MPP_INI")) || !"0".equals(flags.get("DPC_MODE")))
                throw new IllegalStateException("DM_BASELINE_PROFILE_UNQUALIFIED");
        } catch (SQLException failure) {
            throw catalogFailure(failure);
        }
    }

    static void lockTable(Connection connection, String qualifiedTable) throws SQLException, SyncFailure {
        if (connection.getAutoCommit()) throw new IllegalStateException("DM_BASELINE_TRANSACTION_REQUIRED");
        try (var statement = connection.createStatement()) {
            statement.setQueryTimeout(10);
            statement.execute("LOCK TABLE " + qualifiedTable + " IN SHARE ROW EXCLUSIVE MODE NOWAIT");
        } catch (SQLException failure) {
            if (failure.getErrorCode() == -6409 || failure.getErrorCode() == -6407)
                throw new SyncFailure("DM_BASELINE_TABLE_BUSY", "TARGET_PREPARE", true,
                        "DM_BASELINE_TABLE_BUSY", failure, null, 0, null);
            throw failure;
        }
    }

    static void requirePlainTable(Connection connection, String schema, String table, boolean business)
            throws SQLException, SyncFailure {
        try {
            if (!found(connection, """
                    SELECT 1 FROM SYS.DBA_TABLES WHERE OWNER=? AND TABLE_NAME=? AND STATUS='VALID'
                        AND TEMPORARY='N' AND PARTITIONED='NO' AND IOT_TYPE='IOT' AND CLUSTER_NAME IS NULL
                    """, schema, table)) throw unsupported();
            if (found(connection, "SELECT 1 FROM SYS.DBA_TRIGGERS WHERE TABLE_OWNER=? AND TABLE_NAME=?", schema, table))
                throw new IllegalStateException("TARGET_TRIGGERS_REQUIRE_PLAN");
            var key = requirePrimaryKey(connection, schema, table);
            if (found(connection, """
                    SELECT 1 FROM SYS.DBA_CONSTRAINTS WHERE R_OWNER=? AND R_CONSTRAINT_NAME=? AND CONSTRAINT_TYPE='R'
                    """, schema, key.name)) throw new IllegalStateException("TARGET_FOREIGN_KEYS_REQUIRE_PLAN");
            if (found(connection, """
                    SELECT 1 FROM SYS.DBA_TAB_COLS WHERE OWNER=? AND TABLE_NAME=?
                        AND (HIDDEN_COLUMN='YES' OR VIRTUAL_COLUMN='YES'%s)
                    """.formatted(business ? " OR DATA_DEFAULT IS NOT NULL" : ""), schema, table)) throw unsupported();
            requireIndexes(connection, schema, table, key);
        } catch (SQLException failure) {
            throw catalogFailure(failure);
        }
    }

    private record PrimaryKey(String name, String indexOwner, String indexName) {}

    private static PrimaryKey requirePrimaryKey(Connection connection, String schema, String table) throws SQLException {
        PrimaryKey key = null;
        try (var query = prepare(connection, """
                SELECT CONSTRAINT_TYPE,STATUS,VALIDATED,DEFERRABLE,CONSTRAINT_NAME,INDEX_OWNER,INDEX_NAME
                    FROM SYS.DBA_CONSTRAINTS WHERE OWNER=? AND TABLE_NAME=?
                """, schema, table); var rows = query.executeQuery()) {
            while (rows.next()) {
                String type = rows.getString(1);
                if ("R".equals(type)) throw new IllegalStateException("TARGET_FOREIGN_KEYS_REQUIRE_PLAN");
                if (key != null || !"P".equals(type) || !"ENABLED".equals(rows.getString(2))
                        || !"VALIDATED".equals(rows.getString(3)) || !"NOT DEFERRABLE".equals(rows.getString(4)))
                    throw unsupported();
                key = new PrimaryKey(rows.getString(5), rows.getString(6), rows.getString(7));
            }
        }
        if (key == null || key.name == null || key.indexOwner == null || key.indexName == null) throw unsupported();
        return key;
    }

    private static void requireIndexes(Connection connection, String schema, String table, PrimaryKey key) throws SQLException {
        boolean seenPrimary = false;
        try (var query = prepare(connection, """
                SELECT OWNER,INDEX_NAME,INDEX_TYPE,STATUS,UNIQUENESS FROM SYS.DBA_INDEXES
                    WHERE TABLE_OWNER=? AND TABLE_NAME=?
                """, schema, table); var rows = query.executeQuery()) {
            while (rows.next()) {
                boolean isPrimary = key.indexOwner.equals(rows.getString(1)) && key.indexName.equals(rows.getString(2));
                if (!Set.of("NORMAL", "CLUSTER").contains(String.valueOf(rows.getString(3)))
                        || !"VALID".equals(rows.getString(4)) || !isPrimary && !"NONUNIQUE".equals(rows.getString(5)))
                    throw unsupported();
                seenPrimary |= isPrimary;
            }
        }
        if (!seenPrimary) throw unsupported();
    }

    private static boolean found(Connection connection, String sql, String first, String second) throws SQLException {
        try (var query = prepare(connection, sql, first, second); var rows = query.executeQuery()) { return rows.next(); }
    }

    private static PreparedStatement prepare(Connection connection, String sql, String first, String second) throws SQLException {
        var query = connection.prepareStatement(sql);
        try {
            query.setString(1, first);
            query.setString(2, second);
            query.setQueryTimeout(5);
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
        if (failure.getErrorCode() == -5504)
            throw new SyncFailure("DM_BASELINE_CATALOG_GRANTS_REQUIRED", "TARGET_PREPARE", false,
                    "DM_BASELINE_CATALOG_GRANTS_REQUIRED", failure, null, 0, null);
        return failure;
    }
}
