package io.github.rivomesh.cdc;

import io.github.rivomesh.SyncFailure;

import java.sql.Connection;
import java.sql.SQLException;

/** Existing-table adoption for the single logged GBase 8s SQLI database. */
final class Gbase8sExistingBaseline {
    private Gbase8sExistingBaseline() {}

    static void lockPlainTable(Connection connection, String name, String qualifiedName) throws SQLException, SyncFailure {
        if (connection.getAutoCommit()) throw new IllegalStateException("GBASE8S_BASELINE_TRANSACTION_REQUIRED");
        try (var lock = connection.createStatement()) {
            lock.setQueryTimeout(10);
            lock.execute("LOCK TABLE " + qualifiedName + " IN EXCLUSIVE MODE");
        } catch (SQLException failed) {
            var isam = failed.getNextException();
            if (failed.getErrorCode() == -289 && isam != null && isam.getErrorCode() == -154)
                throw new SyncFailure("GBASE8S_BASELINE_TABLE_BUSY", "TARGET_PREPARE", true,
                        "Wait for the competing GBase 8s transaction to complete", failed, null, 0, null);
            throw failed;
        }
        int tableId;
        try (var query = connection.prepareStatement("""
                SELECT tabid,tabname,tabtype,locklevel,flags,partnum,secpolicyid,protgranularity
                  FROM systables WHERE LOWER(tabname)=LOWER(?)
                """)) {
            query.setString(1, name);
            try (var rows = query.executeQuery()) {
                // RAW tables also report T and R. Flags and native partitions have separate meanings.
                if (!rows.next() || (tableId = rows.getInt(1)) < 100 || !name.equals(rows.getString(2))
                        || !"T".equals(rows.getString(3)) || !"R".equals(rows.getString(4)) || !loggedTableFlags(rows.getInt(5))
                        || rows.wasNull() || rows.getInt(6) <= 0 || rows.getInt(7) != 0 || rows.wasNull()
                        || rows.getString(8) != null || rows.next())
                    throw new IllegalStateException("TARGET_BASELINE_UNSUPPORTED_TABLE");
            }
        }
        try (var query = connection.prepareStatement("""
                SELECT constrid FROM sysconstraints WHERE tabid=? AND constrtype NOT IN ('P','N')
                UNION ALL SELECT constrid FROM sysreferences WHERE ptabid=?
                UNION ALL SELECT trigid FROM systriggers WHERE tabid=?
                UNION ALL SELECT colno FROM sysdefaults WHERE tabid=?
                UNION ALL SELECT i.tabid FROM sysindexes i WHERE i.tabid=? AND i.idxtype='U'
                  AND NOT EXISTS (SELECT 1 FROM sysconstraints k
                                   WHERE k.tabid=i.tabid AND k.idxname=i.idxname AND k.constrtype='P')
                """)) {
            for (int parameter = 1; parameter <= 5; parameter++) query.setInt(parameter, tableId);
            try (var rows = query.executeQuery()) {
                if (rows.next()) throw new IllegalStateException("TARGET_BASELINE_UNSUPPORTED_TABLE");
            }
        }
    }

    private static boolean loggedTableFlags(int flags) {
        // The verified 8.8 writer reports 0x4000 for its own logged receipt tables.
        return flags == 0 || flags == 0x4000;
    }
}
