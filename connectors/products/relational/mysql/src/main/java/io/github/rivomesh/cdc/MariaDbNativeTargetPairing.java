package io.github.rivomesh.cdc;

import java.sql.Connection;
import java.sql.SQLException;

public final class MariaDbNativeTargetPairing extends MysqlVariantPairing {
    @Override public String sourceProduct() { return "MARIADB"; }

    @Override public String checkConnection(Connection db) throws SQLException {
        return MysqlVariantProfile.verifyWritable(db, sourceProduct());
    }
}
