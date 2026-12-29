package io.github.rivomesh.sqlserver;

import io.github.rivomesh.api.JdbcSqlTarget;
import io.github.rivomesh.api.JdbcVendorProfile;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;

public final class SqlServerVendorProfile implements JdbcVendorProfile, io.github.rivomesh.api.ReplicationProfile.RowChangeTarget {
    @Override public String product() { return "SQLSERVER"; }
    @Override public String driver() { return SqlServerTargetDialect.DRIVER; }
    @Override public String endpointPrefix() { return "jdbc:sqlserver://"; }
    @Override public DiagnosticAddressReader diagnosticAddressReader() {
        return (authority, parameters) -> {
            // Named instances can use a dynamic port.
            if (!authority.contains("\\")) {
                Integer port = parameters.matches("(?is).*;\\s*instanceName\\s*=.*") ? null : 1433;
                return new DiagnosticAddress(authority, port, null);
            }
            var named = authority.split("\\\\", -1);
            if (named.length != 2 || !named[1].matches("[A-Za-z0-9_]{1,128}(:[0-9]{1,5})?")) return null;
            var parts = named[1].split(":", 2);
            String endpoint = named[0] + (parts.length == 2 ? ":" + parts[1] : "");
            return new DiagnosticAddress(endpoint, null, parts[0]);
        };
    }

    @Override public io.github.rivomesh.api.JdbcTargetObjectMigration targetObjectMigration() {
        return SqlServerTargetObjectMigration.INSTANCE;
    }

    @Override public JdbcSqlTarget sqlTarget() { return SqlServerTargetDialect.INSTANCE; }
    @Override public Map<String, String> checkWriter(Connection connection) throws SQLException {
        return SqlServerTargetDialect.check(connection);
    }
}
