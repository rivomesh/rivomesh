package io.github.rivomesh;

import io.github.rivomesh.api.JdbcVendorProfile;
import io.github.rivomesh.cdc.Gbase8cProfile;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;

public final class Gbase8cJdbcProfile implements JdbcVendorProfile, io.github.rivomesh.api.ReplicationProfile.RowChangeTarget {
    private static final PgTarget TARGET = new PgTarget(new PgCatalogReceiptLayout(true, false),
            "c.relkind='r' AND c.relpersistence='p' AND c.parttype='n' AND COALESCE('orientation=row'=ANY(c.reloptions),false)", """
                CASE WHEN COALESCE('enable_rowsecurity=true'=ANY(c.reloptions),false) THEN 'ROW_SECURITY_ENABLED'
                     WHEN EXISTS (SELECT 1 FROM pg_catalog.pg_rlspolicy p WHERE p.polrelid=c.oid) THEN 'ROW_SECURITY_POLICY_PRESENT'
                END
                """.strip(), true, true, false, true, true);

    @Override public java.util.Set<String> legacySourceProducts() { return java.util.Set.of("ORACLE"); }

    @Override public PgTarget pgTarget() { return TARGET; }
    @Override public String product() { return Gbase8cSourceProvider.PRODUCT; }
    @Override public String driver() { return Gbase8cSourceProvider.DRIVER; }
    @Override public String endpointPrefix() { return Gbase8cSourceProvider.PREFIX; }

    @Override public Map<String, String> checkWriter(Connection connection) throws SQLException {
        return Gbase8cProfile.check(connection);
    }
}
