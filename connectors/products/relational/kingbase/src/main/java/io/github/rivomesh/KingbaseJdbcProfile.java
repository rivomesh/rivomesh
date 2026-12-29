package io.github.rivomesh;

import io.github.rivomesh.api.JdbcVendorProfile;
import io.github.rivomesh.cdc.KingbaseProfile;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;

public final class KingbaseJdbcProfile implements JdbcVendorProfile, io.github.rivomesh.api.ReplicationProfile.RowChangeTarget {
    private static final PgTarget TARGET = new PgTarget(new PgCatalogReceiptLayout(false, true),
            "c.relkind='r' AND c.relpersistence='p'", "CASE WHEN c.relrowsecurity THEN 'ROW_SECURITY_ENABLED' END",
            true, true, true);

    @Override public java.util.Set<String> legacySourceProducts() { return java.util.Set.of("ORACLE"); }

    @Override public PgTarget pgTarget() { return TARGET; }
    @Override public String product() { return KingbaseSourceProvider.PRODUCT; }
    @Override public String driver() { return KingbaseSourceProvider.DRIVER; }
    @Override public String endpointPrefix() { return KingbaseSourceProvider.PREFIX; }

    @Override public Map<String, String> checkWriter(Connection connection) throws SQLException {
        return KingbaseProfile.check(connection);
    }
}
