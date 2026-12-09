package io.github.rivomesh;

import io.github.rivomesh.api.JdbcTableCatalog;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

final class PostgresqlTableCatalog {
    private PostgresqlTableCatalog() {}

    static List<String> tables(Connection connection, JdbcTableCatalog.Page page) throws SQLException {
        String name = "table_name COLLATE \"C\"";
        String excluded = String.join(",", Collections.nCopies(page.excluded().size(), "?"));
        String sql = "SELECT table_name FROM information_schema.tables WHERE table_schema = ?"
                + (page.after() == null ? "" : " AND " + name + " > ?")
                + (page.included().isEmpty() ? "" : " AND table_name::text = ANY (?)")
                + (excluded.isEmpty() ? "" : " AND LOWER(table_name) NOT IN (" + excluded + ")")
                + " ORDER BY " + name + " LIMIT ?";
        var included = page.included().isEmpty() ? null
                : connection.createArrayOf("text", page.included().toArray(String[]::new));
        try (var query = connection.prepareStatement(sql)) {
            query.setQueryTimeout(5);
            query.setString(1, page.namespace());
            int index = 2;
            if (page.after() != null) query.setString(index++, page.after());
            if (included != null) query.setArray(index++, included);
            for (String table : page.excluded()) query.setString(index++, table);
            query.setInt(index, page.limit());
            var tables = new ArrayList<String>();
            try (var rows = query.executeQuery()) {
                while (rows.next()) tables.add(rows.getString(1));
            }
            return tables;
        } finally {
            if (included != null) included.free();
        }
    }
}
