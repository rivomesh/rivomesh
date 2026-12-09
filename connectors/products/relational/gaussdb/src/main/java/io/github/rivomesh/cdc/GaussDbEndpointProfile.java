package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JdbcEndpointProfile;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;

public final class GaussDbEndpointProfile implements JdbcEndpointProfile {
    @Override public String product() { return "GAUSSDB"; }
    @Override public String unqualifiedWriteCode() { return GaussTargetProfile.DISTRIBUTED_WRITE_UNQUALIFIED; }

    @Override public boolean allowsRoleProbeSessionSetup(Map<String, String> identity) {
        return "STANDALONE".equals(identity.get("topology"));
    }

    @Override public boolean blocksSnapshotStart(String code) { return GaussTargetProfile.blocksSnapshotStart(code); }

    @Override public Map<String, String> inspect(Connection connection, Purpose purpose) throws SQLException {
        return switch (purpose) {
            case OBSERVE -> GaussTargetProfile.observe(connection, product());
            case CATALOG -> GaussTargetProfile.check(connection, product());
            case WRITE -> GaussTargetProfile.requireWritable(connection, product());
        };
    }
}
