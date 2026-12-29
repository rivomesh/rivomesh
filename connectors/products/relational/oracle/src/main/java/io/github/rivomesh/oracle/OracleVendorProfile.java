package io.github.rivomesh.oracle;

import io.github.rivomesh.OracleJdbcAddress;
import io.github.rivomesh.api.JdbcSqlTarget;
import io.github.rivomesh.api.JdbcVendorProfile;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

public final class OracleVendorProfile implements JdbcVendorProfile, io.github.rivomesh.api.ReplicationProfile.RowChangeTarget {
    @Override public String product() { return "ORACLE"; }
    @Override public String driver() { return OracleConnection.DRIVER; }
    @Override public String endpointPrefix() { return "jdbc:oracle:thin:@"; }
    @Override public boolean authenticationRejected(SQLException failure) { return failure.getErrorCode() == 1017; }
    @Override public boolean validEndpoint(String endpoint) { return OracleJdbcAddress.isValid(endpoint); }
    @Override public SourcePermissions sourcePermissions() { return OracleFlowGrants::source; }

    @Override public io.github.rivomesh.api.JdbcTargetObjectMigration targetObjectMigration() {
        return OracleTargetObjectMigration.INSTANCE;
    }

    @Override public JdbcSqlTarget sqlTarget() { return OracleTargetDialect.INSTANCE; }
    @Override public List<String> physicalIdentity(Connection connection) throws SQLException {
        return OracleConnection.identity(connection);
    }
    @Override public Map<String, String> checkWriter(Connection connection) throws SQLException {
        return OracleConnection.check(connection);
    }
}
