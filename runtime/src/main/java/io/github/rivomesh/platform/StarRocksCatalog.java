package io.github.rivomesh.platform;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.cdc.AnalyticalJdbcProfile;
import io.github.rivomesh.cdc.TargetProduct;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

final class StarRocksCatalog {
    private StarRocksCatalog() {}

    static List<ConnectionExplorer.Item> browse(ConnectionRegistry.Definition definition,
            ConnectionExplorer.BrowseSelection selection, ConnectionExplorer.Kind kind) throws SQLException {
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
        if (kind == ConnectionExplorer.Kind.COLUMN && selection.after() != null) {
            try { ordinal = Integer.parseInt(selection.after()); }
            catch (NumberFormatException invalid) { throw new IllegalArgumentException("CONNECTION_EXPLORER_REQUEST_INVALID"); }
            if (ordinal < 1) throw new IllegalArgumentException("CONNECTION_EXPLORER_REQUEST_INVALID");
        }
        try (var connection = JdbcConnections.open("com.mysql.cj.jdbc.Driver", definition.endpoint(), definition.username(),
                definition.credential(), ConnectionExplorer.timeoutProperties("STARROCKS"))) {
            try { AnalyticalJdbcProfile.verify(connection, TargetProduct.STARROCKS); }
            catch (IllegalStateException mismatch) { throw new TaskService.Conflict("CONNECTION_EXPLORER_PROFILE_MISMATCH"); }
            try (var query = connection.prepareStatement(sql + " LIMIT " + (selection.limit() + 1))) {
                query.setQueryTimeout(5);
                String after = selection.after() == null ? "" : selection.after();
                if (kind == ConnectionExplorer.Kind.CATALOG) query.setString(1, after);
                else {
                    query.setString(1, selection.catalog());
                    if (kind == ConnectionExplorer.Kind.TABLE) query.setString(2, after);
                    else {
                        query.setString(2, selection.table());
                        query.setInt(3, ordinal);
                    }
                }
                var result = new ArrayList<ConnectionExplorer.Item>();
                try (var rows = query.executeQuery()) {
                    while (rows.next()) {
                        result.add(new ConnectionExplorer.Item(rows.getString(1), rows.getString(2),
                                kind == ConnectionExplorer.Kind.COLUMN ? rows.getInt(3) : null));
                    }
                }
                return result;
            }
        }
    }
}
