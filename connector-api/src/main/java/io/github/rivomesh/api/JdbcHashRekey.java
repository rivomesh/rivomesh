package io.github.rivomesh.api;

import io.github.rivomesh.api.JdbcHashPartitions.Layout;
import io.github.rivomesh.api.JdbcHashPartitions.ReceiptScope;
import io.github.rivomesh.api.JdbcHashPartitions.Shards;
import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;
import io.github.rivomesh.cdc.TableSchema;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

/** Native replacement of a partition key inside the host's fenced destination transaction. */
public interface JdbcHashRekey {
    record Rows(int count, String sha256) {}
    record Physical(Layout layout, List<String> indexOids, String attributes, Rows rows) {}
    record Applied(String approval, Physical before, Physical after) {}

    /** The stored layout of a route before or after key replacement. */
    record RouteShape(String key, Integer partitions, List<String> namespaces, Integer bucket) {}

    default boolean supportsSource(String product) { return false; }

    default boolean supportsRoute(RouteShape route) { return false; }

    default boolean supportsDriver(String driver) { return false; }

    default Map<String, String> connectionOptions(String endpoint) {
        throw new UnsupportedOperationException("HASH_SHARD_REKEY_CONNECTION_UNSUPPORTED");
    }

    default void begin(Connection connection) throws SQLException {
        throw new UnsupportedOperationException("HASH_SHARD_REKEY_SESSION_UNSUPPORTED");
    }

    default void lockParent(Connection connection, Relation parent) throws SQLException {
        throw new UnsupportedOperationException("HASH_SHARD_REKEY_LOCK_UNSUPPORTED");
    }

    Physical observe(Connection connection, Relation parent, Shards shards, TableSchema table, Layout layout) throws Exception;
    Applied replace(Connection connection, ReceiptScope scope, Relation parent, Shards candidate,
                    TableSchema table, Physical before, String approval) throws Exception;
    void save(Connection connection, ReceiptScope scope, String table, Applied proof) throws SQLException;
    void verify(Connection connection, ReceiptScope scope, String table, Applied expected) throws SQLException;
}
