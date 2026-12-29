package io.github.rivomesh.cdc;

import java.sql.Connection;
import java.sql.SQLException;

public final class OceanBaseNativeTargetPairing extends MysqlVariantPairing {
    @Override public String sourceProduct() { return "OCEANBASE"; }

    @Override public String checkConnection(Connection db) throws SQLException {
        return OceanBaseProfile.check(db).get("tenantId");
    }
}
