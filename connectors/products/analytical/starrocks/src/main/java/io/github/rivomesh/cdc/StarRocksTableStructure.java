package io.github.rivomesh.cdc;

import io.github.rivomesh.api.NativeSnapshotProvider.Login;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static io.github.rivomesh.cdc.AnalyticalTableStructure.*;

public final class StarRocksTableStructure {
    private StarRocksTableStructure() {}

    public static List<String> tables(Login login, boolean hideInternal, String namespace, String after, int limit) throws Exception {
        try (var connection = starRocks(login); var query = connection.prepareStatement(
                tableQuery(after, limit, hideInternal ? " AND LEFT(TABLE_NAME, 4) <> '_rm_'" : ""))) {
            bind(query, parameters(namespace, after));
            List<String> tables = new ArrayList<>();
            try (var rows = query.executeQuery()) {
                while (rows.next()) tables.add(rows.getString(1));
            }
            return tables;
        }
    }

    public static Map<String,Object> describe(Login login, String namespace, String table) throws Exception {
        try (var connection = starRocks(login)) {
            String type;
            try (var query = connection.prepareStatement(
                    "SELECT TABLE_TYPE FROM information_schema.tables WHERE TABLE_SCHEMA=? AND TABLE_NAME=?")) {
                bind(query, new String[]{namespace, table});
                try (var rows = query.executeQuery()) {
                    if (!rows.next()) throw new IllegalArgumentException("STRUCTURE_TABLE_NOT_VISIBLE");
                    type = rows.getString(1);
                }
            }
            List<Map<String, Object>> columns = new ArrayList<>();
            try (var query = connection.prepareStatement(columnQuery())) {
                bind(query, new String[]{namespace, table});
                try (var rows = query.executeQuery()) {
                    while (rows.next()) add(columns, properties("name", rows.getString("COLUMN_NAME"),
                            "type", rows.getString("DATA_TYPE"), "nullable", rows.getString("IS_NULLABLE"),
                            "position", rows.getString("ORDINAL_POSITION")));
                }
            }
            return result(table, type, columns, List.of(), List.of(),
                    List.of("primaryKeys", "indexes", "foreignKeys", "constraints"));
        }
    }

    private static java.sql.Connection starRocks(Login login) throws Exception {
        var connection = login.jdbc().open("com.mysql.cj.jdbc.Driver", login.endpoint(), login.username(),
                login.credential(), Map.of("connectTimeout", "5000", "socketTimeout", "12000", "enableQueryTimeouts", "false"));
        try {
            StarRocksProfile.version(connection);
            return connection;
        } catch (Exception failure) {
            try { connection.close(); } catch (Exception close) { failure.addSuppressed(close); }
            throw failure;
        }
    }
}
