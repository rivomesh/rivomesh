package io.github.rivomesh;

import io.github.rivomesh.api.JdbcWritePermissions;

import java.sql.Connection;
import java.sql.SQLException;

public final class OpenGaussWritePermissions implements JdbcWritePermissions.Provider {
    private static final JdbcWritePermissions PERMISSIONS = new PgColumnWritePermissions("""
            c.relkind='r' AND c.relpersistence='p' AND c.parttype='n'
                AND NOT COALESCE('orientation=column'=ANY(c.reloptions),false)
            """.strip(), "CASE WHEN " + PostgresRelationCatalog.rowSecurity(true) + " THEN 'ROW_SECURITY_ENABLED' END",
            OpenGaussWritePermissions::catalogSupported, true);

    @Override public JdbcWritePermissions writePermissions(String product) {
        return "OPENGAUSS".equals(product) ? PERMISSIONS : null;
    }

    private static boolean catalogSupported(Connection db) {
        try (var query = db.createStatement()) {
            query.setQueryTimeout(1);
            try (var rows = query.executeQuery("""
                    SELECT datcompatibility FROM pg_catalog.pg_database
                    WHERE datname=pg_catalog.current_database()
                    """)) {
                if (!rows.next()) return false;
                String mode = rows.getString(1);
                return "PG".equals(mode) || "A".equals(mode);
            }
        } catch (SQLException unavailable) {
            return false;
        }
    }
}
