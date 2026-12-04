package io.github.rivomesh.cdc;

import io.github.rivomesh.api.AnalyticalCatalog;
import io.github.rivomesh.api.NativeSnapshotProvider;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public final class StarRocksCatalog {
    private StarRocksCatalog() {}

    public static List<AnalyticalCatalog.Item> browse(NativeSnapshotProvider.Login login,
            NativeSnapshotProvider.CatalogSelection selection, AnalyticalCatalog.Kind kind, Map<String, String> options) throws SQLException {
        String sql = switch (kind) {
            case CATALOG -> """
                    SELECT SCHEMA_NAME, NULL, NULL FROM information_schema.SCHEMATA
                    WHERE SCHEMA_NAME NOT IN ('information_schema','mysql','sys') AND SCHEMA_NAME > ?
                    ORDER BY SCHEMA_NAME
                    """;
            case TABLE -> """
                    SELECT TABLE_NAME, TABLE_TYPE, NULL FROM information_schema.TABLES
                    WHERE TABLE_SCHEMA = ? AND TABLE_NAME > ? ORDER BY TABLE_NAME
                    """;
            case COLUMN -> """
                    SELECT COLUMN_NAME, DATA_TYPE, ORDINAL_POSITION FROM information_schema.COLUMNS
                    WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND ORDINAL_POSITION > ? ORDER BY ORDINAL_POSITION
                    """;
            default -> throw new IllegalArgumentException("CONNECTION_EXPLORER_REQUEST_INVALID");
        };
        int ordinal = 0;
        if (kind == AnalyticalCatalog.Kind.COLUMN && selection.after() != null) {
            try { ordinal = Integer.parseInt(selection.after()); }
            catch (NumberFormatException invalid) { throw new IllegalArgumentException("CONNECTION_EXPLORER_REQUEST_INVALID"); }
            if (ordinal < 1) throw new IllegalArgumentException("CONNECTION_EXPLORER_REQUEST_INVALID");
        }
        try (var connection = login.jdbc().open("com.mysql.cj.jdbc.Driver", login.endpoint(), login.username(),
                login.credential(), options)) {
            try { StarRocksProfile.version(connection); }
            catch (IllegalStateException mismatch) { throw new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_PROFILE_MISMATCH"); }
            try (var query = connection.prepareStatement(sql + " LIMIT " + (selection.limit() + 1))) {
                query.setQueryTimeout(5);
                String after = selection.after() == null ? "" : selection.after();
                if (kind == AnalyticalCatalog.Kind.CATALOG) query.setString(1, after);
                else {
                    query.setString(1, selection.catalog());
                    if (kind == AnalyticalCatalog.Kind.TABLE) query.setString(2, after);
                    else {
                        query.setString(2, selection.table());
                        query.setInt(3, ordinal);
                    }
                }
                var result = new ArrayList<AnalyticalCatalog.Item>();
                try (var rows = query.executeQuery()) {
                    while (rows.next()) {
                        result.add(new AnalyticalCatalog.Item(rows.getString(1), rows.getString(2),
                                kind == AnalyticalCatalog.Kind.COLUMN ? rows.getInt(3) : null));
                    }
                }
                return result;
            }
        }
    }
}
