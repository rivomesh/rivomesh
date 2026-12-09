package io.github.rivomesh.api;

import java.sql.Connection;
import java.sql.SQLException;

/** SQL dialect for existing JDBC journal layouts. Transaction ordering and fencing are owned by the journal. */
public interface JdbcJournalDialect {
    default int spiVersion() { return ConnectorProtocol.SPI.version(); }
    String product();
    default String legacyDriver() { return null; }
    default void validateNamespace(String namespace, String username) {}

    default void checkConnection(Connection connection, String namespace) throws SQLException {}
    default void checkProvisioning(Connection connection) throws SQLException {}
    default boolean createsNamespace() { return true; }
    default boolean releasesSavepoints() { return true; }
    default int consistentReadIsolation() { return Connection.TRANSACTION_REPEATABLE_READ; }
    default String identityPayloadLength() { return "OCTET_LENGTH(payload)"; }
    default boolean createObject(Connection connection, String sql, String namespace) throws SQLException { return false; }
    boolean matches(Connection connection) throws SQLException;
    String textType();
    String epochMillisQuery();
    String durableTableQuery();
    boolean schemaExists(Connection connection, String schema) throws SQLException;
    boolean missingTable(SQLException failure);
    default boolean duplicate(SQLException failure) { return false; }
    default String updateLock() { return " FOR UPDATE"; }
    default String limit(String rows) { return " LIMIT " + rows; }
    default boolean lockLimitedReads() { return true; }
    default String createSql(String sql, String quotedSchema) { return sql; }
}
