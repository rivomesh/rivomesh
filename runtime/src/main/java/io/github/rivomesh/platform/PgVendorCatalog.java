package io.github.rivomesh.platform;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Locale;

/** Product-specific catalog admission before using the conservative PostgreSQL dictionary subset. */
final class PgVendorCatalog {
    private PgVendorCatalog() {}

    static void verify(Connection connection, boolean kingbase) throws SQLException {
        String product = connection.getMetaData().getDatabaseProductName();
        String name = kingbase ? "kingbase" : "gbase8c";
        String version = scalar(connection, "SELECT pg_catalog.version()");
        if (!contains(product, name) || !contains(version, name)
                || !kingbase && !"GBase8c".equalsIgnoreCase(product))
            throw mismatch();
        String mode = scalar(connection, kingbase ? "SHOW database_mode" : "SHOW sql_compatibility");
        if (!"pg".equalsIgnoreCase(mode) || !"UTF8".equalsIgnoreCase(scalar(connection, "SHOW server_encoding")))
            throw mismatch();
    }

    private static String scalar(Connection connection, String sql) throws SQLException {
        try (var statement = connection.prepareStatement(sql)) {
            statement.setQueryTimeout(5);
            statement.setMaxRows(1);
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) throw mismatch();
                String value = rows.getString(1);
                return value == null ? null : value.strip();
            }
        }
    }

    private static boolean contains(String value, String name) {
        return value != null && value.toLowerCase(Locale.ROOT).contains(name);
    }

    private static TaskService.Conflict mismatch() {
        return new TaskService.Conflict("CONNECTION_EXPLORER_PROFILE_MISMATCH");
    }
}
