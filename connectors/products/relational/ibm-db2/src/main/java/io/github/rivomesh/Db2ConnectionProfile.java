package io.github.rivomesh;

import io.github.rivomesh.api.JdbcSqlTarget;
import io.github.rivomesh.api.JdbcVendorProfile;

import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;
import java.util.regex.Pattern;

public final class Db2ConnectionProfile implements JdbcVendorProfile, io.github.rivomesh.api.ReplicationProfile.RowChangeTarget {
    static final Db2ConnectionProfile INSTANCE = new Db2ConnectionProfile();
    static final String PRODUCT = "IBM_DB2";
    static final String DRIVER = "com.ibm.db2.jcc.DB2Driver";
    private static final Pattern ADDRESS = Pattern.compile(
            "jdbc:db2://(\\[[0-9A-Fa-f:.]+\\]|[A-Za-z0-9.-]+)(?::([0-9]{1,5}))?/([A-Za-z0-9_@$#]+)"
                    + "(?::sslConnection=(true|false);)?");

    @Override public JdbcSqlTarget sqlTarget() { return Db2TargetDialect.INSTANCE; }

    @Override public String product() { return PRODUCT; }
    @Override public String driver() { return DRIVER; }
    @Override public String endpointPrefix() { return "jdbc:db2://"; }

    @Override public boolean validEndpoint(String endpoint) {
        if (endpoint == null) return false;
        var address = ADDRESS.matcher(endpoint);
        if (!address.matches()) return false;
        String port = address.group(2);
        try {
            return URI.create("tcp://" + address.group(1)).getHost() != null
                    && (port == null || Integer.parseInt(port) > 0 && Integer.parseInt(port) <= 65535);
        } catch (IllegalArgumentException invalid) {
            return false;
        }
    }

    @Override public Map<String, String> checkWriter(Connection connection) throws SQLException {
        String version = connection.getMetaData().getDatabaseProductVersion();
        if (version == null || !version.startsWith("SQL")) throw new IllegalArgumentException("DB2_LUW_PROFILE_REQUIRED");
        return Map.of("database", currentDatabase(connection), "version", version);
    }

    @Override public String currentDatabase(Connection connection) throws SQLException {
        try (var query = connection.prepareStatement("VALUES CURRENT SERVER")) {
            query.setQueryTimeout(5);
            try (var row = query.executeQuery()) {
                if (row.next()) return row.getString(1).stripTrailing();
            }
        }
        throw new SQLException("DB2_DATABASE_IDENTITY_UNAVAILABLE");
    }
}
