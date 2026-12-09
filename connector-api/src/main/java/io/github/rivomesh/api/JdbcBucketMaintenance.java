package io.github.rivomesh.api;

import io.github.rivomesh.api.JdbcCrossDatabaseRoutes.Database;
import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.function.Consumer;

/** Native catalog checks and connection policy for offline redistribution between existing shard buckets. */
public interface JdbcBucketMaintenance {
    enum Operation { EXCHANGE, EXPANSION }

    record Participant(boolean supported, String role, String roleId) {}

    /** A key and a native row image in the stable representation used for approval and replay. */
    record Row(Long key, String image) {}

    /** Validates catalogs ordered by logical bucket. */
    default boolean supportsTopology(Operation operation, List<Database> catalogs) {
        return false;
    }

    /** Visits up to the requested number of rows in key order on the caller's transaction. */
    default void visitRows(Connection connection, Relation relation, String key, int limit, Consumer<Row> visitor)
            throws SQLException {
        throw new UnsupportedOperationException("JDBC_TARGET_BUCKET_ROWS_UNSUPPORTED");
    }

    default void replaceRows(Connection connection, Relation relation, List<String> images) throws SQLException {
        throw new UnsupportedOperationException("JDBC_TARGET_BUCKET_ROWS_UNSUPPORTED");
    }

    void configure(Connection connection, Operation operation) throws SQLException;

    Participant inspectParticipant(Connection connection, int minimumPreparedTransactions) throws SQLException;

    void pin(Connection connection, Relation relation, Operation operation) throws SQLException;

    void reserveNamespace(Connection connection, String schema) throws SQLException;

    boolean supportsBusinessRelation(Connection connection, Relation relation, String roleId) throws SQLException;

    String transactionReceipt(Connection connection, Relation job, String task, String target, String ambiguityCode)
            throws SQLException;
}
