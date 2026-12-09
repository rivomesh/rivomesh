package io.github.rivomesh.api;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;

/**
 * Database-native operations for an accepted JDBC control driver.
 * The host owns the control schema, protocol version and transactions.
 */
public interface JdbcControlDialect {
    String driver();

    default boolean acceptsEndpoint(String url) { return false; }

    /** Apply control-store connection timeouts to the configured endpoint. */
    String connectionUrl(String url);

    void initializeSession(Connection connection) throws SQLException;

    /** Check that control writes to this table have the expected durability and semantics. */
    boolean isDurableTable(Connection connection, String namespace, String table) throws SQLException;

    /** Read Unix epoch milliseconds from the database's current wall clock. */
    long nowMillis(Connection connection) throws SQLException;

    /** Hold the bootstrap lock until the connection closes. */
    void lockBootstrap(Connection connection, String namespace) throws SQLException;

    default String namespaceDdl() { return "CREATE SCHEMA IF NOT EXISTS "; }

    default String tableSuffix() { return ""; }

    default String payloadType() { return "TEXT"; }

    default String quote(String identifier) { return "\"" + identifier + "\""; }

    default boolean sharesJournalTransaction() { return true; }

    default boolean supportsSplitStoreHandoff() { return true; }

    /** Creates a control index using the engine's duplicate-index semantics. */
    default void ensureIndex(Connection connection, String namespace, String table, String name, String columns)
            throws SQLException {
        try (var statement = connection.createStatement()) {
            statement.setQueryTimeout(5);
            statement.execute("CREATE INDEX IF NOT EXISTS " + quote(name) + " ON "
                    + quote(namespace) + "." + quote(table) + " (" + columns + ")");
        }
    }

    /** Verifies any physical table requirements beyond existence after bootstrap. */
    default void checkTables(Connection connection, String namespace, List<String> tables,
                             boolean missingIsInvalidEngine) throws SQLException {}

    final class LayoutFailure extends RuntimeException {
        public LayoutFailure(String code) { super(code); }
    }

    final class BootstrapUnavailable extends SQLException {}

    default int spiVersion() { return ConnectorProtocol.SPI.version(); }
}
