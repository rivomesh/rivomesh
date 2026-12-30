package io.github.rivomesh;

import io.github.rivomesh.api.RestrictedJdbcQueryProvider;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;

/** Transaction guards shared by the restricted PG and Gauss query dialects. */
public abstract class PgReadOnlyQuery implements RestrictedJdbcQueryProvider, RestrictedJdbcQueryProvider.Dialect {
    @Override public List<String> queryDatabases(Connection connection) throws SQLException {
        prepare(connection, statement -> statement.setQueryTimeout(3));
        return PgWorkspaceCatalog.readableDatabases(connection);
    }

    void prepare(Connection connection, StatementUse statements) throws SQLException {
        connection.setAutoCommit(false);
        execute(connection, statements, "SET TRANSACTION READ ONLY");
        execute(connection, statements, "SET LOCAL search_path TO pg_catalog");
        execute(connection, statements, "SET LOCAL statement_timeout TO '" + RestrictedJdbcQueryProvider.queryTimeoutSeconds() + "s'");
    }

    static void execute(Connection connection, StatementUse statements, String sql) throws SQLException {
        try (var statement = connection.prepareStatement(sql)) {
            statements.use(statement);
            statement.execute();
        }
    }
}
