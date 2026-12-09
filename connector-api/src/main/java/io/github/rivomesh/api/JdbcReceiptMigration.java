package io.github.rivomesh.api;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

/** Native operations used to certify and rename a transactional target's receipt layout. */
public interface JdbcReceiptMigration {
    record ObjectIdentity(String name, long id, String type) {}

    long databaseIdentity(Connection connection) throws SQLException;

    long qualifiedDatabaseIdentity(Connection connection) throws SQLException;

    String ddlAutoCommit(Connection connection) throws SQLException;

    Map<String, ObjectIdentity> catalog(Connection connection, String schema, List<String> names) throws SQLException;

    void requireNoDependencies(Connection connection, String schema, String name) throws SQLException;

    void rename(Connection connection, String schema, String previous, String current) throws SQLException;

    void createIntent(Connection connection, String schema, String table, String encoded) throws SQLException;
}
