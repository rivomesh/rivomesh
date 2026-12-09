package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JournalStoreProvider;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.Set;

/** Storage, clock and error semantics of the historical InnoDB journal. */
public final class MysqlJournalCatalog implements JournalStoreProvider.LegacyCatalog {
    @Override public String driver() { return "com.mysql.cj.jdbc.Driver"; }

    @Override public JournalStoreProvider.PlacementProbe placementProbe(String product) {
        if (!"MYSQL".equals(product)) return null;
        var connectionProfile = new JournalStoreProvider.ConnectionProfile(driver(), "jdbc:mysql://",
                "connectTimeout=3000&socketTimeout=4000&autoReconnect=false", 0, List.of("SELECT 1"));
        return new JournalStoreProvider.PlacementProbe() {
            @Override public JournalStoreProvider.ConnectionProfile connectionProfile() { return connectionProfile; }

            @Override public Connection connect(String url, String username, String password) throws SQLException {
                var properties = new Properties();
                properties.setProperty("user", username);
                if (password != null) properties.setProperty("password", password);
                return new com.mysql.cj.jdbc.Driver().connect(connectionProfile.probeUrl(url), properties);
            }
        };
    }

    @Override public boolean matchesMetadata(String name) { return MysqlVariantProfile.journalDriverName(name); }

    @Override public void checkWriter(Connection connection, String product) throws SQLException {
        if (product != null && MysqlVariantProfile.known(product)) {
            MysqlVariantProfile.verify(connection, product);
            MysqlVariantProfile.configureWriter(connection, product);
        }
        if (MysqlWireProfiles.legacy(product)) MysqlWireProfiles.require(product).openWriter(connection);
    }

    @Override public String quote(String identifier) { return "`" + identifier + "`"; }
    @Override public String textType() { return "LONGTEXT"; }
    @Override public String createNamespace(String identifier) { return "CREATE DATABASE IF NOT EXISTS " + identifier; }

    @Override public String createObject(String sql) {
        return sql.startsWith("CREATE TABLE ") ? sql + " ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin" : sql;
    }

    @Override public String epochMillisQuery() { return "SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)"; }

    @Override public String journalObjectsQuery() {
        return "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME IN (?,?)";
    }

    @Override public String durableEvidenceQuery(String product) {
        var nativeProfile = MysqlWireProfiles.find(product);
        return "SELECT " + (nativeProfile == null ? "ENGINE='InnoDB'" : nativeProfile.journalEnginePredicate())
                + " AND TABLE_COLLATION='utf8mb4_bin' FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?";
    }

    @Override public boolean duplicate(SQLException failure) { return failure.getErrorCode() == 1062; }
    @Override public boolean missingNamespace(SQLException failure) {
        return failure.getErrorCode() == 1049 && "42000".equals(failure.getSQLState());
    }

    @Override public boolean createIndexIfAbsent(Connection connection, String namespace, String table, String index,
                                                  String qualifiedTable, String columns) throws SQLException {
        if (!connection.getMetaData().getDatabaseProductName().toLowerCase(java.util.Locale.ROOT).contains("mysql"))
            return false;
        try (var indexes = connection.getMetaData().getIndexInfo(namespace, null, table, false, false)) {
            while (indexes.next()) if (index.equals(indexes.getString("INDEX_NAME"))) return true;
        }
        try (var session = connection.createStatement()) {
            session.execute("CREATE INDEX " + quote(index) + " ON " + qualifiedTable + " (" + columns + ")");
        } catch (SQLException failure) {
            if (failure.getErrorCode() != 1061) throw failure;
        }
        return true;
    }

    @Override public Set<String> retainedObjects() {
        return Set.of("mysql_query_failure", "approved_mysql_ddl", "approved_mysql_ddl_intent");
    }

    @Override public void requireTransactionalTables(Connection connection, String product, String namespace,
                                                     List<String> tables, String nonTransactional, String missing) throws SQLException {
        var nativeProfile = MysqlWireProfiles.find(product);
        String parameters = String.join(",", Collections.nCopies(tables.size(), "?"));
        try (var query = connection.prepareStatement("SELECT ENGINE FROM information_schema.TABLES"
                + " WHERE TABLE_SCHEMA=? AND (@@lower_case_table_names<>0 OR BINARY TABLE_SCHEMA=BINARY ?)"
                + " AND TABLE_NAME IN (" + parameters + ")")) {
            query.setString(1, namespace);
            query.setString(2, namespace);
            for (int i = 0; i < tables.size(); i++) query.setString(i + 3, tables.get(i));
            try (var rows = query.executeQuery()) {
                int count = 0;
                while (rows.next()) {
                    count++;
                    String engine = rows.getString(1);
                    if (!(nativeProfile == null ? "InnoDB".equalsIgnoreCase(engine) : nativeProfile.transactionalEngine(engine)))
                        throw new IllegalStateException(nonTransactional);
                }
                if (count != tables.size()) throw new IllegalStateException(missing);
            }
        }
    }

    @Override public void verifyDeliveryTiming(Connection connection, String namespace, List<String> tables) throws SQLException {
        try (var query = connection.prepareStatement("SELECT ENGINE,TABLE_COLLATION FROM information_schema.TABLES"
                + " WHERE TABLE_SCHEMA=? AND TABLE_NAME IN (?,?)")) {
            query.setString(1, namespace);
            for (int i = 0; i < tables.size(); i++) query.setString(i + 2, tables.get(i));
            try (var rows = query.executeQuery()) {
                int count = 0;
                while (rows.next()) {
                    if (!"InnoDB".equalsIgnoreCase(rows.getString(1)) || !"utf8mb4_bin".equalsIgnoreCase(rows.getString(2)))
                        throw new IllegalStateException("DELIVERY_TIMING_STORAGE_INVALID");
                    count++;
                }
                if (count != tables.size()) throw new IllegalStateException("DELIVERY_TIMING_STORAGE_INVALID");
            }
        }
    }
}
