package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JdbcEndpointProfile;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;

public final class OpenGaussEndpointProfile implements JdbcEndpointProfile {
    @Override public String product() { return "OPENGAUSS"; }
    @Override public boolean checksTargetPairing() { return true; }

    @Override public Map<String, String> inspect(Connection connection, Purpose purpose) throws SQLException {
        return GaussServerIdentity.requireOpenGauss(GaussServerIdentity.serverVersion(connection));
    }
}
