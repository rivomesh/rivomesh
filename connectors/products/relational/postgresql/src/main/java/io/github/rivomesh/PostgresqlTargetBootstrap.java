package io.github.rivomesh;

import io.github.rivomesh.api.JdbcTargetDialect;
import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLTransactionRollbackException;
import java.util.List;
import java.util.stream.Collectors;

import static io.github.rivomesh.PostgresqlTargetProtocol.quote;

/** PostgreSQL DDL for ordinary target provisioning. */
final class PostgresqlTargetBootstrap implements JdbcTargetDialect.Bootstrap {
    static final PostgresqlTargetBootstrap INSTANCE = new PostgresqlTargetBootstrap();

    private PostgresqlTargetBootstrap() {}

    @Override public void createNamespace(Connection connection, String schema) throws SQLException {
        executeCreate(connection, "CREATE SCHEMA IF NOT EXISTS " + quote(schema));
    }

    @Override public void createCheckpointTables(Connection connection, String schema) throws SQLException {
        String job = qualified(new Relation(schema, PostgresqlTargetProtocol.receiptName("job")));
        executeCreate(connection, "CREATE TABLE IF NOT EXISTS " + job + """
                 (pipeline_id VARCHAR(128) NOT NULL, subscription_id VARCHAR(128) NOT NULL,
                  fingerprint VARCHAR(64) NOT NULL, generation VARCHAR(128) NOT NULL,
                  epoch BIGINT NOT NULL, stream_seq BIGINT NOT NULL, transaction_id VARCHAR(512),
                  transaction_hash VARCHAR(64), PRIMARY KEY (pipeline_id, subscription_id))
                """);
        String table = qualified(new Relation(schema, PostgresqlTargetProtocol.receiptName("table")));
        executeCreate(connection, "CREATE TABLE IF NOT EXISTS " + table + """
                 (pipeline_id VARCHAR(128) NOT NULL, subscription_id VARCHAR(128) NOT NULL,
                  table_id VARCHAR(64) NOT NULL, schema_version INTEGER NOT NULL, schema_hash VARCHAR(64) NOT NULL,
                  snapshot_id VARCHAR(36), snapshot_state VARCHAR(16), next_part INTEGER NOT NULL,
                  row_count BIGINT NOT NULL, last_part_hash VARCHAR(64), PRIMARY KEY (pipeline_id, subscription_id, table_id))
                """);
    }

    @Override public void createTable(Connection connection, Relation relation, String definition) throws SQLException {
        executeCreate(connection, "CREATE TABLE IF NOT EXISTS " + qualified(relation) + " (" + definition + ")");
    }

    @Override public void createIndex(Connection connection, Relation relation, String index, List<String> columns,
                                      boolean unique) throws SQLException {
        String keys = columns.stream().map(PostgresqlTargetProtocol::quote).collect(Collectors.joining(","));
        executeCreate(connection, (unique ? "CREATE UNIQUE INDEX " : "CREATE INDEX ") + quote(index) + " ON "
                + qualified(relation) + " (" + keys + ")");
    }

    private static String qualified(Relation relation) {
        return quote(relation.schema()) + "." + quote(relation.name());
    }

    private static void executeCreate(Connection connection, String sql) throws SQLException {
        try (var statement = connection.createStatement()) {
            statement.execute(sql);
        } catch (SQLException failure) {
            String state = failure.getSQLState();
            if (!("42P06".equals(state) || "42P07".equals(state) || "42710".equals(state) || "23505".equals(state))) {
                throw failure;
            }
            // PostgreSQL aborts the caller's transaction on a concurrent catalog conflict.
            if (!connection.getAutoCommit()) {
                throw new SQLTransactionRollbackException("TARGET_CATALOG_RETRY", "40001", failure);
            }
        }
    }
}
