package io.github.rivomesh.cdc;

import java.sql.Connection;
import java.sql.SQLException;

public final class PolarDbNativeTargetPairing extends MysqlVariantPairing {
    @Override public String sourceProduct() { return "POLARDB"; }

    @Override public String checkConnection(Connection db) throws SQLException {
        return MysqlVariantProfile.verifyWritable(db, sourceProduct());
    }
}
