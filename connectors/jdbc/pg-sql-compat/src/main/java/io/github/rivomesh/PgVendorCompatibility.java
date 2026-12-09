package io.github.rivomesh;

import java.sql.Connection;
import java.sql.SQLException;

/** Native journal and receipt rules for the established PG-compatible profiles. */
public final class PgVendorCompatibility {
    private PgVendorCompatibility() {}

    public record Journal(boolean relational, boolean explicitNamespace) {
        public PgCompatibleJournalDialect transactions() {
            return relational ? PgCompatibleJournalDialect.INSTANCE : null;
        }

        public void requireCurrentLayout(Connection connection, String namespace) throws SQLException {
            PgCompatibleJournalDialect.INSTANCE.requireCurrentLayout(connection, namespace);
        }

        public boolean namespaceExists(Connection connection, String namespace) throws SQLException {
            return PgCompatibleJournalDialect.INSTANCE.namespaceExists(connection, namespace);
        }
    }

    public static Journal journal(String product, String databaseProduct, String driver, boolean requiresExplicitNamespace) {
        boolean relational = PgCompatibleJournalDialect.INSTANCE.compatibleProduct(databaseProduct);
        // These drivers or engines require a catalog check before CREATE SCHEMA.
        boolean explicitNamespace = "io.github.rivomesh.gaussdb.jdbc.Driver".equals(driver)
                || requiresExplicitNamespace;
        return new Journal(relational, explicitNamespace);
    }
}
