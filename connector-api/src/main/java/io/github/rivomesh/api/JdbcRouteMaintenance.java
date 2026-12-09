package io.github.rivomesh.api;

import io.github.rivomesh.api.JdbcHashPartitions.ReceiptScope;
import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;

/** Physical relation changes and native evidence within the host's route cutover transaction. */
public interface JdbcRouteMaintenance {
    void lock(Connection connection, Relation relation, boolean nowait) throws SQLException;
    void ensureNamespace(Connection connection, String schema) throws SQLException;

    default boolean exists(Connection connection, Relation relation) throws SQLException {
        throw new UnsupportedOperationException("JDBC_TARGET_ROUTE_RELATION_LOOKUP_UNSUPPORTED");
    }

    /** Formats the physical identifier for the existing cutover result. */
    default String relationName(Relation relation) {
        throw new UnsupportedOperationException("JDBC_TARGET_ROUTE_RELATION_LOOKUP_UNSUPPORTED");
    }
    void move(Connection connection, Relation before, Relation after) throws SQLException;
    String objectFingerprint(Connection connection, List<String> relationIds) throws SQLException;
    void saveRenameReceipt(Connection connection, ReceiptScope scope, String table, String proof) throws SQLException;
    void requireRenameReceipt(Connection connection, ReceiptScope scope, String table, String proof) throws SQLException;
}
