package io.github.rivomesh.api;

import java.sql.Connection;
import java.sql.SQLException;

/** Bound relation query shared by JDBC catalog readers. */
public final class JdbcCatalogQuery {
    public static final String INFORMATION_SCHEMA_CONSTRAINTS = """
            SELECT constraint_name,constraint_type FROM information_schema.table_constraints
            WHERE table_schema=? AND table_name=? AND constraint_type IN ('CHECK','UNIQUE')
            ORDER BY constraint_name
            """;

    private JdbcCatalogQuery() {}

    public static java.sql.PreparedStatement query(Connection connection, String sql, String namespace, String table)
            throws SQLException {
        var query = connection.prepareStatement(sql);
        try {
            query.setQueryTimeout(5);
            query.setMaxRows(AnalyticalCatalog.ROW_LIMIT + 1);
            query.setString(1, namespace);
            query.setString(2, table);
            return query;
        } catch (SQLException failure) {
            try { query.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

}
