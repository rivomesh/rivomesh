package io.github.rivomesh.api;

import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

/** Native partition topology and its durable identity within the host's destination transaction. */
public interface JdbcHashPartitions {
    record Shards(String key, List<Relation> partitions) {
        public Shards { partitions = List.copyOf(partitions); }
    }
    record Layout(String hash, List<String> relationIds) {
        public Layout { relationIds = List.copyOf(relationIds); }
    }
    record ReceiptScope(String pipeline, String subscription, Relation table) {}

    default JdbcHashRekey rekey() { throw new UnsupportedOperationException("HASH_SHARD_REKEY_UNSUPPORTED"); }
    default JdbcHashReshape reshape() { throw new UnsupportedOperationException("HASH_SHARD_RESHAPE_UNSUPPORTED"); }

    default void requireVersion(Connection connection) throws SQLException {}

    boolean exists(Connection connection, Relation relation) throws SQLException;
    void create(Connection connection, ReceiptScope receipts, Relation parent, Shards shards,
                String columnDefinition) throws SQLException;
    void createLeaves(Statement sql, Relation parent, Shards shards) throws SQLException;
    Layout observe(Connection connection, Relation parent, Shards shards) throws SQLException;
    void register(Connection connection, ReceiptScope receipts, String tableId, Relation parent, Shards shards) throws SQLException;
    Layout verifiedLayout(Connection connection, ReceiptScope receipts, String tableId, Relation parent, Shards shards)
            throws SQLException;
    void relocateReceipt(Connection connection, ReceiptScope receipts, String tableId, Relation parent, Shards shards,
                         Layout before) throws SQLException;
    void updateLayoutReceipt(Connection connection, ReceiptScope receipts, String tableId, Layout before, Layout after)
            throws SQLException;
}
