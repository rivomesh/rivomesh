package io.github.rivomesh.api;

import com.fasterxml.jackson.databind.JsonNode;

import java.io.IOException;
import java.util.List;
import java.util.Map;

/** Executes a single validated and authorized workspace change. The host owns the approval ledger. */
public interface JdbcWorkspaceWriteProvider {
    enum State { COMMITTED, ROLLED_BACK, OUTCOME_UNKNOWN }
    enum Type { BOOLEAN, INTEGER, BIGINT, TEXT }
    enum Operation {
        INSERT, UPDATE, ADD_COLUMN;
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

    record Outcome(State state, String code, StatementEvidence statement) {
        public Outcome(State state, String code) { this(state, code, null); }
        @Override public String toString() { return "Outcome[state=" + state + ", code=" + code + "]"; }
    }
    record Identity(String database, String table, String storage, String fingerprint) {
        public boolean samePhysicalTable(Identity other) {
            return database.equals(other.database) && table.equals(other.table) && storage.equals(other.storage);
        }
    }

    record Table(String schema, String name, String key, Type keyType, Map<String, Type> fields) {
        public Table { fields = Map.copyOf(fields); }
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
    Identity inspect(RestrictedJdbcQueryProvider.Endpoint endpoint, Table table, boolean ddl);
    Outcome execute(RestrictedJdbcQueryProvider.Endpoint endpoint, Table table, Identity identity, Column ddlColumn,
                    Change change, BeforeCommit beforeCommit);
}
