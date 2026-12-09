package io.github.rivomesh;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Set;

/** PostgreSQL connector operations for its native target layout. */
public final class PostgresqlTargetProtocol {
    public static final String CURRENT_RECEIPT_PREFIX = PgWireReceiptSchema.CURRENT_RECEIPT_PREFIX;
    public static final String LEGACY_RECEIPT_PREFIX = PgWireReceiptSchema.LEGACY_RECEIPT_PREFIX;
    public static final Set<String> RECEIPT_TABLES = PgWireReceiptSchema.RECEIPT_TABLES;
    public static final String LEGACY_WRITE_WITNESS = PgWireReceiptSchema.LEGACY_WRITE_WITNESS;
    public static final String CURRENT_WRITE_WITNESS = PgWireReceiptSchema.CURRENT_WRITE_WITNESS;

    private PostgresqlTargetProtocol() {}

    public static String quote(String name) {
        return PgIdentifier.quote(name);
    }

    public static String receiptName(String suffix) {
        return PgWireReceiptSchema.receiptName(suffix);
    }

    public static void requireCurrentLayout(Connection connection, String schema) throws SQLException {
        PgWireReceiptSchema.requireCurrentLayout(connection, schema);
    }
}
