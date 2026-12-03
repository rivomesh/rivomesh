package io.github.rivomesh.api;

import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

/** Product policy for a shared transactional JDBC engine. The engine owns the DML and receipt commit. */
public interface JdbcTargetProvider {
    enum Engine { POSTGRESQL }

    record Profile(String product, String name, String id, Engine engine, String logoResource,
                   List<ConnectorProvider.Option> options) {
        public Profile { options = List.copyOf(options); }
    }

    record Database(String name, String version, String identity) {}

    default int spiVersion() { return ConnectorProtocol.SPI.version(); }
    Profile profile();

    /** Validate the URL without contacting the database or reading credentials. */
    void validateEndpoint(String endpoint);

    /** Validate normalized per-task options. */
    void validateOptions(Map<String, String> options);

    /** Return a canonical endpoint/database key for task-level resource admission. */
    String destinationKey(String endpoint);

    /** Read product version and physical database identity using the task login. */
    Database inspect(Connection connection) throws SQLException;

    /** Read visible schemas in lexical order. Return up to limit entries after the exclusive cursor. */
    List<String> schemas(Connection connection, String after, int limit) throws SQLException;

    /** Refuse a receipt layout that this profile cannot read. This operation is read-only. */
    void checkReceiptLayout(Connection connection, String schema) throws SQLException;

    /** Adapt a type produced by the shared engine. Binding and receipt semantics remain those of that engine. */
    String columnType(TableSchema.Column column, String engineType, Map<String, String> options);
}
