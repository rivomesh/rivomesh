package io.github.rivomesh.cdc;

import io.github.rivomesh.PgCatalogReceiptLayout;
import io.github.rivomesh.api.JdbcReceiptLayout;
import io.github.rivomesh.api.JdbcTargetProvider;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Set;

/** Established openGauss receipts, also used when an old shared-family ID resolves to openGauss. */
public final class OpenGaussReceiptProfile implements JdbcTargetProvider.LegacyReceiptProfile, io.github.rivomesh.api.ReplicationProfile.RowChangeTarget {
    private static final JdbcReceiptLayout LAYOUT = new PgCatalogReceiptLayout(true, true);

    @Override public Set<String> products() { return Set.of("GAUSS", "OPENGAUSS"); }
    @Override public String family() { return "GAUSS"; }
    @Override public JdbcReceiptLayout layout() { return LAYOUT; }

    @Override public ColumnMapping columnMapping(TableSchema.Column column) {
        return GaussDbTextArray.target(column);
    }

    @Override public boolean select(Connection connection, String product) throws SQLException {
        return "OPENGAUSS".equals(product) || GaussServerIdentity.connectedToOpenGauss(connection);
    }

    @Override public boolean matchesMigrationServer(Connection connection, String product) throws SQLException {
        if (!"OPENGAUSS".equals(product)) return GaussServerIdentity.connectedToOpenGauss(connection);
        GaussServerIdentity.requireOpenGauss(GaussServerIdentity.serverVersion(connection));
        return true;
    }

    @Override public String baselineMismatchCode() { return "TARGET_BASELINE_OPENGAUSS_REQUIRED"; }

    @Override public void configureBaselineLock(Statement session) throws SQLException {
        session.execute("SET LOCAL lockwait_timeout = '20s'");
    }
}
