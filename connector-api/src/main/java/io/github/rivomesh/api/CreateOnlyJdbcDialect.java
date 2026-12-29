package io.github.rivomesh.api;

import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;
import io.github.rivomesh.cdc.Cell;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

/** Shared bootstrap for quoted SQL engines with fresh business tables. */
public abstract class CreateOnlyJdbcDialect implements JdbcTargetDialect, JdbcTargetDialect.Bootstrap {
    protected static void execute(Connection connection, String sql) throws SQLException {
        try (var statement = connection.createStatement()) { statement.execute(sql); }
    }

    protected static String quote(String name) { return "\"" + name.replace("\"", "\"\"") + "\""; }
    protected static String name(Relation relation) { return quote(relation.schema()) + "." + quote(relation.name()); }

    @Override public Bootstrap bootstrap() { return this; }
    @Override public boolean matchesSharedDdlServer(Connection connection) { return false; }
    @Override public String receiptTableName(String role) { return "rm_sink_" + role; }
    @Override public String ownershipTable() { return JdbcOwnershipLayout.CURRENT_TABLE; }
    @Override public void checkOwnershipLayout(Connection connection, String schema) {}
    @Override public void createUnclaimedOwnership(Connection connection, String schema) throws SQLException {
        ensureOwnership(connection, schema);
    }
    @Override public void ensureOwnership(Connection connection, String schema) throws SQLException {
        ensureTable(connection, new Relation(schema, ownershipTable()), JdbcOwnershipLayout.COLUMNS);
    }
    @Override public void createNamespace(Connection connection, String schema) throws SQLException {
        execute(connection, "CREATE SCHEMA IF NOT EXISTS " + quote(schema));
    }
    @Override public void createCheckpointTables(Connection connection, String schema) throws SQLException {
        ensureTable(connection, new Relation(schema, receiptTableName("job")), """
                (pipeline_id VARCHAR(128) NOT NULL, subscription_id VARCHAR(128) NOT NULL,
                 fingerprint VARCHAR(64) NOT NULL, generation VARCHAR(128) NOT NULL, epoch BIGINT NOT NULL,
                 stream_seq BIGINT NOT NULL, transaction_id VARCHAR(512), transaction_hash VARCHAR(64),
                 PRIMARY KEY(pipeline_id,subscription_id))
                """);
        ensureTable(connection, new Relation(schema, receiptTableName("table")), """
                (pipeline_id VARCHAR(128) NOT NULL, subscription_id VARCHAR(128) NOT NULL, table_id VARCHAR(64) NOT NULL,
                 schema_version INTEGER NOT NULL, schema_hash VARCHAR(64) NOT NULL, snapshot_id VARCHAR(36),
                 snapshot_state VARCHAR(16), next_part INTEGER NOT NULL, row_count BIGINT NOT NULL, last_part_hash VARCHAR(64),
                 PRIMARY KEY(pipeline_id,subscription_id,table_id))
                """);
    }
    @Override public void createTable(Connection connection, Relation relation, String definition) throws SQLException {
        ensureTable(connection, relation, " (" + definition + ")");
    }
    protected void ensureTable(Connection connection, Relation relation, String columns) throws SQLException {
        execute(connection, "CREATE TABLE IF NOT EXISTS " + name(relation) + columns);
    }
    @Override public void createIndex(Connection connection, Relation relation, String index, List<String> columns, boolean unique)
            throws SQLException {
        var keys = columns.stream().map(CreateOnlyJdbcDialect::quote).toList();
        execute(connection, "CREATE " + (unique ? "UNIQUE " : "") + "INDEX " + quote(relation.schema()) + "." + quote(index)
                + " ON " + name(relation) + " (" + String.join(",", keys) + ")");
    }
    @Override public boolean supportsExistingBusinessStructure() { return false; }
    @Override public boolean supportsRecoveryReceipts() { return false; }
    @Override public boolean supportsFailureReview() { return false; }
    @Override public boolean supportsExistingBaseline() { return false; }
    @Override public boolean allowsKeyOnlyBeforeImage(TableSchema table) { return false; }
    @Override public Map<String, String> checkpointConnectionProperties() { return Map.of(); }
    @Override public String databaseTime(Connection connection) { throw unsupported(); }
    @Override public void boundRecoveryLocks(Connection connection) {}
    @Override public void prepareUniqueReview(Connection connection, long maximumMillis, boolean modifying) { throw unsupported(); }
    @Override public void verifyUniqueReviewRelation(Connection connection, String schema, String table) { throw unsupported(); }
    @Override public JdbcTargetSchemaChanges schemaChanges() { throw unsupported(); }
    @Override public void prepareBaseline(Connection connection) { throw unsupported(); }
    @Override public void checkBaselineTable(Connection connection, String schema, String table) { throw unsupported(); }
    private static UnsupportedOperationException unsupported() {
        return new UnsupportedOperationException("JDBC_TARGET_MAINTENANCE_UNSUPPORTED");
    }

    @Override public String nativeColumnType(TableSchema.Column column) {
        return switch (column.type) {
            case BOOLEAN, INT64, UINT64, DECIMAL, FLOAT32, FLOAT64, DATE, DATETIME -> null;
            case STRING -> {
                if (column.length <= 0 || column.length > 4000) throw new IllegalStateException("JDBC_TARGET_PROFILE_UNSUPPORTED");
                yield null;
            }
            default -> throw new IllegalStateException("JDBC_TARGET_PROFILE_UNSUPPORTED");
        };
    }
    @Override public Boolean nativeColumnMatches(TableSchema.Column column, int type, String name, int scale) { return null; }
    @Override public boolean bindNative(PreparedStatement s, int index, TableSchema.Column column, String value) throws SQLException { return false; }
    @Override public Cell readNative(ResultSet rows, int index, TableSchema.Column column) throws SQLException { return null; }
}
