package io.github.rivomesh.cdc;

import com.mysql.cj.conf.PropertyKey;
import com.mysql.cj.jdbc.ConnectionImpl;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collection;
import java.util.stream.Collectors;

/** Verifies a preloaded OceanBase MySQL target under native, session-scoped business table locks. */
final class OceanBaseExistingBaseline {
    private static final int LOCK_TIMEOUT_MILLIS = 15_000;
    private static final String VERSION = "5.7.25-OceanBase_CE-v4.3.5.6";
    private static final String DIRECT_SESSION_REQUIRED = "TARGET_BASELINE_OCEANBASE_DIRECT_SESSION_REQUIRED";

    private OceanBaseExistingBaseline() {}

    @FunctionalInterface
    interface CatalogVisibility {
        void check(Connection connection) throws Exception;
    }

    static void requireProfile(Connection connection, CatalogVisibility catalogVisibility) throws Exception {
        if (!VERSION.equals(OceanBaseProfile.check(connection).get("version")))
            throw new IllegalStateException("TARGET_BASELINE_OCEANBASE4356_REQUIRED");
        if (!(connection instanceof ConnectionImpl direct)
                || direct.getPropertySet().getBooleanProperty(PropertyKey.autoReconnect).getValue()
                || direct.getPropertySet().getBooleanProperty(PropertyKey.autoReconnectForPools).getValue())
            throw new IllegalStateException(DIRECT_SESSION_REQUIRED);
        // A restricted catalog can hide inbound foreign keys or triggers that affect the replicated rows.
        catalogVisibility.check(connection);
        session(connection, false);
        try (var query = connection.createStatement();
             var rows = query.executeQuery("SELECT VALUE,SVR_IP,SVR_PORT FROM oceanbase.GV$OB_PARAMETERS WHERE NAME='enable_lock_priority'")) {
            if (!rows.next()) throw tableLockRequired();
            String host = rows.getString(2);
            int port = rows.getInt(3);
            do {
                if (!host.equals(rows.getString(2)) || port != rows.getInt(3))
                    throw new IllegalStateException(DIRECT_SESSION_REQUIRED);
                if (!"true".equalsIgnoreCase(rows.getString(1))) throw tableLockRequired();
            } while (rows.next());
        }
    }

    private static IllegalStateException tableLockRequired() {
        return new IllegalStateException("TARGET_BASELINE_OCEANBASE_TABLE_LOCK_REQUIRED");
    }

    static LockedTables lock(Connection connection, Collection<String> tables) throws SQLException {
        long session = session(connection, false);
        int previous = connection.getNetworkTimeout();
        boolean bounded = previous == 0 || previous > LOCK_TIMEOUT_MILLIS;
        if (bounded) connection.setNetworkTimeout(Runnable::run, LOCK_TIMEOUT_MILLIS);
        try (var statement = connection.createStatement()) {
            // READ locks block business inserts, replacements and DDL even on initially empty tables.
            // Acquire before beginning the receipt transaction and keep this physical session through commit.
            statement.execute("LOCK TABLES " + tables.stream().distinct().map(table -> table + " READ")
                    .collect(Collectors.joining(", ")));
        } finally {
            if (bounded && !connection.isClosed()) connection.setNetworkTimeout(Runnable::run, previous);
        }
        if (session(connection, false) != session) throw new IllegalStateException(DIRECT_SESSION_REQUIRED);
        return new LockedTables(connection, session);
    }

    record LockedTables(Connection connection, long expectedSession) implements io.github.rivomesh.api.MysqlWireProfile.BaselineLock {
        @Override public void verify() throws SQLException {
            if (session(connection, true) != expectedSession) throw new IllegalStateException(DIRECT_SESSION_REQUIRED);
        }

        @Override
        public void close() throws SQLException {
            if (!connection.isClosed()) try (var statement = connection.createStatement()) {
                statement.execute("UNLOCK TABLES");
            }
        }
    }

    private static long session(Connection connection, boolean transactional) throws SQLException {
        try (var statement = connection.createStatement();
             var rows = statement.executeQuery("SELECT ID,PROXY_SESSID,@@autocommit FROM oceanbase.V$OB_SESSION WHERE ID=CONNECTION_ID()")) {
            if (!rows.next() || rows.getObject(2) != null || rows.getInt(3) != (transactional ? 0 : 1))
                throw new IllegalStateException(DIRECT_SESSION_REQUIRED);
            long session = rows.getLong(1);
            if (session <= 0 || rows.next()) throw new IllegalStateException(DIRECT_SESSION_REQUIRED);
            return session;
        }
    }

    static void requirePlainBusinessTable(Connection connection, String schema, String table) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT t.TABLE_TYPE='BASE TABLE' AND t.ENGINE='InnoDB'
                    AND NOT EXISTS (SELECT 1 FROM information_schema.PARTITIONS p
                        WHERE p.TABLE_SCHEMA=t.TABLE_SCHEMA AND p.TABLE_NAME=t.TABLE_NAME AND p.PARTITION_NAME IS NOT NULL)
                    AND NOT EXISTS (SELECT 1 FROM information_schema.TABLE_CONSTRAINTS k
                        WHERE k.TABLE_SCHEMA=t.TABLE_SCHEMA AND k.TABLE_NAME=t.TABLE_NAME AND k.CONSTRAINT_TYPE<>'PRIMARY KEY')
                    AND NOT EXISTS (SELECT 1 FROM information_schema.COLUMNS c
                        WHERE c.TABLE_SCHEMA=t.TABLE_SCHEMA AND c.TABLE_NAME=t.TABLE_NAME
                        AND (c.GENERATION_EXPRESSION<>'' OR LOWER(c.EXTRA) LIKE '%on update%'))
                    AND 1=(SELECT COUNT(*) FROM information_schema.COLUMNS c WHERE c.TABLE_SCHEMA=t.TABLE_SCHEMA
                        AND c.TABLE_NAME=t.TABLE_NAME AND c.COLUMN_KEY='PRI')
                    AND EXISTS (SELECT 1 FROM information_schema.COLUMNS c WHERE c.TABLE_SCHEMA=t.TABLE_SCHEMA
                        AND c.TABLE_NAME=t.TABLE_NAME AND c.COLUMN_KEY='PRI' AND LOWER(c.COLUMN_TYPE) IN ('bigint','bigint(20)'))
                FROM information_schema.TABLES t WHERE t.TABLE_SCHEMA=? AND t.TABLE_NAME=?
                """)) {
            query.setString(1, schema);
            query.setString(2, table);
            try (var rows = query.executeQuery()) {
                if (!rows.next() || !rows.getBoolean(1) || rows.next())
                    throw new IllegalStateException("TARGET_BASELINE_UNSUPPORTED_TABLE");
            }
        }
        requireDependencies(connection, schema, table);
    }

    static void requireDependencies(Connection connection, String schema, String table) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT 1 FROM information_schema.KEY_COLUMN_USAGE
                WHERE (TABLE_SCHEMA=? AND TABLE_NAME=? AND REFERENCED_TABLE_NAME IS NOT NULL)
                   OR (REFERENCED_TABLE_SCHEMA=? AND REFERENCED_TABLE_NAME=?)
                UNION ALL
                SELECT 1 FROM information_schema.TRIGGERS WHERE EVENT_OBJECT_SCHEMA=? AND EVENT_OBJECT_TABLE=? LIMIT 1
                """)) {
            for (int parameter = 1; parameter <= 6; parameter += 2) {
                query.setString(parameter, schema);
                query.setString(parameter + 1, table);
            }
            try (var rows = query.executeQuery()) {
                if (rows.next()) throw new IllegalStateException("REPAIR_DEPENDENCY_PLAN_REQUIRED");
            }
        }
    }
}
