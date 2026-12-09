package io.github.rivomesh.api;

import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;

import java.sql.Connection;
import java.sql.SQLException;

/** Physical adoption receipt and exclusive namespace reservation within the host baseline transaction. */
public interface JdbcAdoptionReceipts {
    record Scope(String metadata, String pipeline, String subscription) {}

    void initialize(Connection connection, Scope scope, String journalNamespace) throws SQLException;
    String find(Connection connection, Scope scope) throws Exception;
    void save(Connection connection, Scope scope, String receipt) throws SQLException;
    void lockMetadata(Connection connection, Relation relation) throws SQLException;
}
