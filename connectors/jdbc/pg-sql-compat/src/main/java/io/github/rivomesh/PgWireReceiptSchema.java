package io.github.rivomesh;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Set;

/** Stable receipt schema shared by JDBC connectors for PostgreSQL-compatible servers. */
public final class PgWireReceiptSchema {
    public static final String CURRENT_RECEIPT_PREFIX = "rm_sink_";
    public static final String LEGACY_RECEIPT_PREFIX = "rm3_sink_";
    public static final Set<String> RECEIPT_TABLES = Set.of("job", "table", "skip", "repair", "compensation",
            "adoption", "adopted_unique", "unique_restore", "writer_ready", "writer_handoff", "writer_continuity");

    public static final String CURRENT_WRITE_WITNESS = "rm_record_target_write";
    public static final String LEGACY_WRITE_WITNESS = "rm3_record_target_write";

    private PgWireReceiptSchema() {}

    public static String receiptName(String suffix) {
        return CURRENT_RECEIPT_PREFIX + suffix;
    }

    public static void requireCurrentLayout(Connection connection, String schema) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT c.relname FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname=? AND left(c.relname, ?) = ?
                """)) {
            query.setQueryTimeout(5);
            query.setString(1, schema);
            query.setInt(2, LEGACY_RECEIPT_PREFIX.length());
            query.setString(3, LEGACY_RECEIPT_PREFIX);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    if (RECEIPT_TABLES.contains(rows.getString(1).substring(LEGACY_RECEIPT_PREFIX.length()))) {
                        throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_REQUIRED");
                    }
                }
            }
        }
    }
}
