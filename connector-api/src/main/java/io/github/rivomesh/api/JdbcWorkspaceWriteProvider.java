package io.github.rivomesh.api;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;

import java.io.IOException;
import java.util.List;
import java.util.Map;

/** Executes validated and authorized workspace changes. The host owns the approval ledger. */
public interface JdbcWorkspaceWriteProvider {
    enum State { COMMITTED, ROLLED_BACK, OUTCOME_UNKNOWN }
    enum Type { BOOLEAN, INTEGER, BIGINT, TEXT }
    enum Operation {
        INSERT, UPDATE, ADD_COLUMN, DELETE;
        public boolean ddl() { return this == ADD_COLUMN; }
    }

    /** A typed value in JDBC bind order. Null represents SQL NULL. */
    record Parameter(Type type, String value) {
        @Override public String toString() { return type.name(); }
    }

    /** Product-generated mutation as submitted to JDBC, with the returned update count if one was available. */
    record StatementEvidence(String sql, List<Parameter> parameters, Integer affectedRows, String sqlState) {
        public StatementEvidence { parameters = List.copyOf(parameters); }
        @Override public String toString() { return "StatementEvidence"; }
    }

    /** Structured driver diagnostics that can be shown to authorized participants. */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    record SqlFailure(String sqlState, String schema, String table, String column, String constraint, Integer position) {
        public SqlFailure {
            if (sqlState != null && !sqlState.matches("[A-Z0-9]{5}")) sqlState = null;
            schema = identifier(schema);
            table = identifier(table);
            column = identifier(column);
            constraint = identifier(constraint);
            if (position != null && (position < 1 || position > 16384)) position = null;
        }

        private static String identifier(String value) {
            if (value == null || value.isBlank() || value.length() > 128
                    || value.codePoints().anyMatch(code -> Character.isISOControl(code) || Character.getType(code) == Character.FORMAT))
                return null;
            return value;
        }
    }

    record Outcome(State state, String code, StatementEvidence statement, List<StatementEvidence> batch,
                   @JsonInclude(JsonInclude.Include.NON_NULL) SqlFailure failure) {
        public Outcome {
            batch = batch == null ? List.of() : List.copyOf(batch);
        }
        public Outcome(State state, String code, StatementEvidence statement, List<StatementEvidence> batch) {
            this(state, code, statement, batch, null);
        }
        public Outcome(State state, String code, StatementEvidence statement) {
            this(state, code, statement, null);
        }
        public Outcome(State state, String code) { this(state, code, null); }
        @Override public String toString() { return "Outcome[state=" + state + ", code=" + code + "]"; }
    }
    record Identity(String database, String table, String storage, String fingerprint) {
        public boolean samePhysicalTable(Identity other) {
            return database.equals(other.database) && table.equals(other.table) && storage.equals(other.storage);
        }
    }

    record Table(String schema, String name, String key, Type keyType, Map<String, Type> fields, boolean allowDelete) {
        public Table { fields = Map.copyOf(fields); }
        public Table(String schema, String name, String key, Type keyType, Map<String, Type> fields) {
            this(schema, name, key, keyType, fields, false);
        }
    }

    record Column(String name, Type type) {}

    record Change(Operation operation, JsonNode key, Map<String, JsonNode> values, Map<String, JsonNode> expected) {
        public Change { values = Map.copyOf(values); expected = Map.copyOf(expected); }
        @Override public String toString() { return operation.name(); }
    }

    final class Rejection extends RuntimeException {
        public Rejection(String code) { super(code); }
    }

    @FunctionalInterface
    interface BeforeCommit {
        void verify() throws IOException;
    }

    default int spiVersion() { return ConnectorProtocol.SPI.version(); }
    String product();
    /** Server-generated result edits using the connection account, never arbitrary SQL or DDL. */
    default Outcome executeGrid(RestrictedJdbcQueryProvider.Endpoint endpoint, Table table, Identity identity, List<Change> changes,
                                BeforeCommit beforeCommit) {
        throw new Rejection("WORKSPACE_WRITE_PRODUCT_UNAVAILABLE");
    }

    /** Logical catalog reported by the driver for the exact saved endpoint. */
    default String gridCatalog(String database) { return database; }

    /** A grid-only connector must not acquire a raw SQL approval route. */
    default boolean gridOnly() { return false; }

    default Outcome executeGrid(RestrictedJdbcQueryProvider.Endpoint endpoint, Table table, Identity identity,
                                List<Change> changes, BeforeCommit beforeCommit, boolean allowPublicKeyRetrieval) {
        return executeGrid(endpoint,table,identity,changes,beforeCommit);
    }

    default Outcome executeGrid(RestrictedJdbcQueryProvider.Endpoint endpoint, Table table, Identity identity,
                                List<Change> changes, BeforeCommit beforeCommit, RestrictedJdbcQueryProvider.Transport transport) {
        return executeGrid(endpoint,table,identity,changes,beforeCommit,transport.allowPublicKeyRetrieval());
    }

    default boolean supportsBatch() { return false; }
    default boolean supportsDdl() { return true; }
    default boolean supportsDelete() { return false; }

    /** Executes all approved rows atomically. A provider must explicitly implement this capability. */
    default Outcome executeBatch(RestrictedJdbcQueryProvider.Endpoint endpoint, Table table, Identity identity, List<Change> changes,
                                 BeforeCommit beforeCommit) {
        throw new Rejection("WORKSPACE_WRITE_BATCH_UNAVAILABLE");
    }
    /** Executes the statement from an immutable approval using the saved connection account. */
    default Outcome executeReviewedSql(RestrictedJdbcQueryProvider.Endpoint endpoint, String sql, BeforeCommit beforeCommit) {
        throw new Rejection("WORKSPACE_WRITE_PRODUCT_UNAVAILABLE");
    }

    Identity inspect(RestrictedJdbcQueryProvider.Endpoint endpoint, Table table, boolean ddl);
    Outcome execute(RestrictedJdbcQueryProvider.Endpoint endpoint, Table table, Identity identity, Column ddlColumn,
                    Change change, BeforeCommit beforeCommit);
}
