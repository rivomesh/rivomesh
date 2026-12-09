package io.github.rivomesh;

import io.github.rivomesh.api.JdbcOwnershipLayout;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Set;

/** Eligibility checks for ownership storage and baseline relations with a compatible system catalog. */
public final class PgRelationChecks {
    private static final PgRelationChecks STANDARD = new PgRelationChecks(false);
    private static final PgRelationChecks NATIVE_COMPATIBILITY = new PgRelationChecks(true);
    private final boolean compatibleCatalog;

    private PgRelationChecks(boolean compatibleCatalog) {
        this.compatibleCatalog = compatibleCatalog;
    }

    public static PgRelationChecks catalog(boolean compatibleCatalog) {
        return compatibleCatalog ? NATIVE_COMPATIBILITY : STANDARD;
    }

    public void requireCurrentOwnership(Connection connection, String schema) throws SQLException {
        requireOwnership(connection, schema, PostgresRelationCatalog.rowSecurity(compatibleCatalog));
    }

    public static void requireOwnership(Connection connection, String schema, String rowSecurity) throws SQLException {
        PostgresRelationCatalog.requireOwnershipLayout(connection, schema, rowSecurity,
                JdbcOwnershipLayout.LEGACY_TABLE, JdbcOwnershipLayout.CURRENT_TABLE);
    }

    public void requirePlainBaseline(Connection connection, String schema, String table) throws SQLException {
        PostgresRelationCatalog.requirePlainBaselineTable(connection, schema, table, compatibleCatalog);
    }

    public void lockWithoutDependencies(Connection connection, String schema, String table, String qualified,
                                        boolean noWait) throws SQLException {
        try (var lock = connection.createStatement()) {
            lock.execute("LOCK TABLE " + qualified + " IN SHARE ROW EXCLUSIVE MODE" + (noWait ? " NOWAIT" : ""));
        }
        String relation = PostgresRelationCatalog.verifyRelation(connection, schema, table, compatibleCatalog);
        PostgresRelationCatalog.foreignKeys(connection, relation, Set.of());
    }
}
