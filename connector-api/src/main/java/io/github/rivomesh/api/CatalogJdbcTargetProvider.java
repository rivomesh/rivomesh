package io.github.rivomesh.api;

import io.github.rivomesh.cdc.TableSchema;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/** Stable catalog projections. Only connector-owned expressions are interpolated. */
public abstract class CatalogJdbcTargetProvider implements JdbcTargetProvider {
    protected abstract String schemaCatalog();
    protected abstract String tableCatalogSql();

    @Override public List<String> schemas(Connection connection, String after, int limit) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT SCHEMA_NAME FROM %s
                WHERE SCHEMA_NAME > ? AND SCHEMA_NAME <> 'INFORMATION_SCHEMA' ORDER BY SCHEMA_NAME LIMIT ?
                """.formatted(schemaCatalog()))) {
            query.setString(1, after == null ? "" : after);
            query.setInt(2, limit);
            return names(query);
        }
    }

    @Override public JdbcTableCatalog tableCatalog() {
        return (connection, page) -> {
            String sql = """
                    SELECT TABLE_NAME FROM %s
                    WHERE TABLE_SCHEMA = ? AND TABLE_NAME > ? AND TABLE_TYPE = 'BASE TABLE'
                    """.formatted(tableCatalogSql()) + tableFilter(" IN ", page.included()) + tableFilter(" NOT IN ", page.excluded())
                    + " ORDER BY TABLE_NAME LIMIT ?";
            try (var query = connection.prepareStatement(sql)) {
                query.setString(1, page.namespace());
                query.setString(2, page.after() == null ? "" : page.after());
                int parameter = 3;
                for (String table : page.included()) query.setString(parameter++, table);
                for (String table : page.excluded()) query.setString(parameter++, table);
                query.setInt(parameter, page.limit());
                return names(query);
            }
        };
    }

    private static String tableFilter(String operator, List<String> names) {
        return names.isEmpty() ? "" : " AND TABLE_NAME" + operator
                + "(" + String.join(",", Collections.nCopies(names.size(), "?")) + ")";
    }

    @Override public void checkReceiptLayout(Connection connection, String schema) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT COUNT(*) FROM %s WHERE TABLE_SCHEMA = ? AND TABLE_NAME IN (?, ?)
                """.formatted(tableCatalogSql()))) {
            query.setString(1, schema);
            query.setString(2, dialect().receiptTableName("job"));
            query.setString(3, dialect().receiptTableName("table"));
            try (var rows = query.executeQuery()) {
                rows.next();
                if (rows.getInt(1) == 1) throw new IllegalStateException("JDBC_TARGET_PROFILE_UNSUPPORTED");
            }
        }
    }

    @Override public String columnType(TableSchema.Column column, String engineType, Map<String, String> options) {
        return engineType;
    }

    private static List<String> names(PreparedStatement query) throws SQLException {
        try (var rows = query.executeQuery()) {
            var result = new ArrayList<String>();
            while (rows.next()) result.add(rows.getString(1));
            return result;
        }
    }

}
