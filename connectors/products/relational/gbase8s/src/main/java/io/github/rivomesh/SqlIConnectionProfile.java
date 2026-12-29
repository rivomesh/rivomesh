package io.github.rivomesh;

import io.github.rivomesh.api.JdbcVendorProfile;
import io.github.rivomesh.api.JdbcSqlTarget;
import io.github.rivomesh.cdc.Gbase8sProfile;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Map;

public final class SqlIConnectionProfile implements JdbcVendorProfile, io.github.rivomesh.api.ReplicationProfile.RowChangeTarget {
    @Override public JdbcSqlTarget sqlTarget() { return Gbase8sProfile.INSTANCE; }

    @Override public String product() { return "GBASE_8S"; }
    @Override public String driver() { return "com.gbasedbt.jdbc.Driver"; }
    @Override public String endpointPrefix() { return "jdbc:gbasedbt-sqli://"; }

    static boolean matches(Connection connection) throws SQLException {
        return "GBase 8s Server".equalsIgnoreCase(connection.getMetaData().getDatabaseProductName());
    }

    @Override public String currentDatabase(Connection connection) throws SQLException {
        try (var statement = connection.createStatement()) {
            statement.setQueryTimeout(5);
            try (var row = statement.executeQuery("SELECT DBINFO('dbname') FROM systables WHERE tabid=1")) {
                return row.next() ? row.getString(1).strip() : null;
            }
        }
    }

    @Override public Map<String, String> checkWriter(Connection connection) throws SQLException {
        String database = currentDatabase(connection);
        if (database == null) throw new IllegalArgumentException("GBASE8S_CONNECTED_DATABASE_MISMATCH");
        return checkWriter(connection, database);
    }

    @Override public Map<String,String> checkWriter(Connection c, String database) throws SQLException {
        if (!matches(c) || !c.getMetaData().getDatabaseProductVersion().startsWith("8.8"))
            throw new IllegalArgumentException("GBASE8S_88_REQUIRED");
        String sql = """
                SELECT d.name, d.is_logging, d.is_buff_log, d.is_ansi, l.dbs_collate
                FROM sysmaster.sysdatabases d JOIN sysmaster.sysdbslocale l ON l.dbs_dbsname=d.name
                WHERE d.name=DBINFO('dbname')
                """;
        try (Statement st = c.createStatement(); ResultSet rows = st.executeQuery(sql)) {
            if (!rows.next() || !database.equals(rows.getString(1).strip()))
                throw new IllegalArgumentException("GBASE8S_CONNECTED_DATABASE_MISMATCH");
            if (rows.getInt(2) != 1 || rows.getInt(3) != 0 || rows.getInt(4) != 0)
                throw new IllegalArgumentException("GBASE8S_UNBUFFERED_NON_ANSI_LOG_REQUIRED");
            if (!"zh_CN.57372".equalsIgnoreCase(rows.getString(5).strip()))
                throw new IllegalArgumentException("GBASE8S_UTF8_REQUIRED");
        }
        try (Statement st = c.createStatement()) {
            st.execute("SET LOCK MODE TO WAIT 5");
        }
        return Map.of("product", "GBase 8s Server", "version", c.getMetaData().getDatabaseProductVersion(),
                "database", database, "logging", "unbuffered", "encoding", "UTF-8");
    }


}
