package io.github.rivomesh;

import io.github.rivomesh.cdc.Codec;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

public final class SqlISnapshotProvider extends JdbcCatalogSnapshotProvider {
    private static final SqlIConnectionProfile PROFILE = new SqlIConnectionProfile();

    @Override public String product() { return "GBASE_8S"; }
    @Override protected String diagnosticProduct() { return "GBASE8S"; }
    @Override protected String driver() { return "com.gbasedbt.jdbc.Driver"; }
    @Override protected String endpointPrefix() { return "jdbc:gbasedbt-sqli://"; }

    @Override protected String tablesSql() {
        return """
                SELECT TRIM(tabname),tabid,CASE WHEN tabtype='T' THEN 1 ELSE 0 END
                FROM systables WHERE owner=? AND tabid>=1000 AND tabtype='T' ORDER BY tabname
                """;
    }

    @Override protected Map<String, String> driverProperties() { return Map.of("DELIMIDENT", "Y", "IFX_SOC_TIMEOUT", "30000"); }

    @Override protected void check(Connection connection, String database) throws SQLException {
        PROFILE.checkWriter(connection, database);
    }

    @Override protected boolean matchesDatabase(Connection connection) throws SQLException { return SqlIConnectionProfile.matches(connection); }

    @Override protected void checkScope(Connection connection, String schema) throws SQLException {
        if (!schema.equalsIgnoreCase(connection.getMetaData().getUserName()))
            throw new IllegalStateException("GBASE8S_SOURCE_OWNER_LOGIN_REQUIRED");
    }

    @Override protected Map<String, String> positionFields(Connection connection, Settings settings) throws SQLException {
        try (var query = connection.createStatement(); var row = query.executeQuery("""
                SELECT TRIM(name), owner, created, partnum FROM sysmaster.sysdatabases
                WHERE name=DBINFO('dbname')
                """)) {
            if (!row.next()) throw new IllegalStateException("GBASE8S_SOURCE_IDENTITY_UNAVAILABLE");
            return Map.of("database", row.getString(1), "system",
                    Codec.sha256(settings.source().endpoint() + "/" + row.getString(2) + "/" + row.getString(3)
                            + "/" + row.getString(4)), "mode", "snapshot");
        }
    }

    @Override public Set<String> publicDiagnosticCodes() {
        var codes = new HashSet<>(super.publicDiagnosticCodes());
        codes.add("GBASE8S_SOURCE_OWNER_LOGIN_REQUIRED");
        return Set.copyOf(codes);
    }
}
