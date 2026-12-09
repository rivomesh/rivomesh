package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JdbcControlDialect;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collections;
import java.util.List;

/** MySQL control-plane storage, independent from per-task synchronization journals. */
public final class MysqlControlDialect implements JdbcControlDialect {
    @Override public String driver() { return "com.mysql.cj.jdbc.Driver"; }

    @Override public boolean acceptsEndpoint(String url) { return url.startsWith("jdbc:mysql:"); }

    @Override public String connectionUrl(String url) {
        return url + (url.contains("?") ? "&" : "?") + "connectTimeout=5000&socketTimeout=5000";
    }

    @Override public void initializeSession(Connection connection) throws SQLException {
        try (var statement = connection.createStatement()) {
            statement.setQueryTimeout(5);
            statement.execute("SET SESSION innodb_lock_wait_timeout=5");
        }
    }

    @Override public boolean isDurableTable(Connection connection, String namespace, String table) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT ENGINE='InnoDB' AND TABLE_COLLATION='utf8mb4_bin'
                FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?
                """)) {
            query.setQueryTimeout(5);
            query.setString(1, namespace);
            query.setString(2, table);
            try (var rows = query.executeQuery()) { return rows.next() && rows.getBoolean(1) && !rows.next(); }
        }
    }

    @Override public long nowMillis(Connection connection) throws SQLException {
        try (var query = connection.prepareStatement("SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)")) {
            query.setQueryTimeout(5);
            try (var rows = query.executeQuery()) { rows.next(); return rows.getLong(1); }
        }
    }

    @Override public void lockBootstrap(Connection connection, String namespace) throws SQLException {
        try (var query = connection.prepareStatement("SELECT GET_LOCK(?,5)")) {
            query.setQueryTimeout(5);
            query.setString(1, "rmc-" + Codec.sha256(namespace).substring(0, 32));
            try (var rows = query.executeQuery()) {
                if (!rows.next() || rows.getInt(1) != 1) throw new BootstrapUnavailable();
            }
        }
    }

    @Override public String namespaceDdl() { return "CREATE DATABASE IF NOT EXISTS "; }
    @Override public String tableSuffix() { return " ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"; }
    @Override public String payloadType() { return "LONGTEXT"; }
    @Override public String quote(String identifier) { return MysqlLayoutSql.quote(identifier); }
    @Override public boolean sharesJournalTransaction() { return false; }
    @Override public boolean supportsSplitStoreHandoff() { return false; }

    @Override public void ensureIndex(Connection connection, String namespace, String table, String name, String columns)
            throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT COUNT(*) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND INDEX_NAME=?
                """)) {
            query.setQueryTimeout(5);
            query.setString(1, namespace);
            query.setString(2, table);
            query.setString(3, name);
            try (var rows = query.executeQuery()) {
                if (rows.next() && rows.getInt(1) > 0) return;
            }
        }
        try (var statement = connection.createStatement()) {
            statement.setQueryTimeout(5);
            statement.execute("CREATE INDEX " + quote(name) + " ON " + quote(namespace) + "." + quote(table)
                    + " (" + columns + ")");
        }
    }

    @Override public void checkTables(Connection connection, String namespace, List<String> tables,
                                      boolean missingIsInvalidEngine) throws SQLException {
        String tableParameters = String.join(",", Collections.nCopies(tables.size(), "?"));
        try (var query = connection.prepareStatement("SELECT ENGINE,TABLE_COLLATION FROM information_schema.TABLES "
                + "WHERE TABLE_SCHEMA=? AND TABLE_NAME IN (" + tableParameters + ")")) {
            query.setQueryTimeout(5);
            query.setString(1, namespace);
            for (int index = 0; index < tables.size(); index++) query.setString(index + 2, tables.get(index));
            try (var rows = query.executeQuery()) {
                int count = 0;
                while (rows.next()) {
                    count++;
                    if (!"InnoDB".equalsIgnoreCase(rows.getString(1))) throw new LayoutFailure("CONTROL_STORE_ENGINE_INVALID");
                    if (!"utf8mb4_bin".equalsIgnoreCase(rows.getString(2))) throw new LayoutFailure("CONTROL_STORE_COLLATION_INVALID");
                }
                if (count != tables.size())
                    throw new LayoutFailure(missingIsInvalidEngine ? "CONTROL_STORE_ENGINE_INVALID" : "CONTROL_STORE_TABLES_MISSING");
            }
        }
    }
}
