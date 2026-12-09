package io.github.rivomesh.api;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;

/** Read-only JDBC grant checks run under the host's timeout and result budget. */
public interface JdbcPermissionReview {
    enum State { OBSERVED, BLOCKED, UNCONFIRMED, NOT_ATTEMPTED }

    record Check(String target, String object, String action, State state, String evidence, String remedy) {}

    record Relation(String namespace, String table) {}

    record Destination(String target, String metadataSchema, String ownershipTable, Iterable<Relation> relations) {}

    @FunctionalInterface
    interface Outcome { Check read(ResultSet rows) throws SQLException; }

    @FunctionalInterface
    interface Target { void inspect(Connection connection, Destination destination, JdbcPermissionReview review); }

    boolean available();

    void record(Check check);

    void query(Connection connection, String target, String object, String action,
               String sql, Outcome outcome, String... values);

    static Check catalogUnavailable(String target, String object, String action) {
        return new Check(target, object, action, State.UNCONFIRMED, "CATALOG_UNAVAILABLE", "REVIEW_CATALOG");
    }

    static Check schemaOutcome(String target, String schema, ResultSet row) throws SQLException {
        String action = "TARGET_DDL";
        if (!row.next()) return catalogUnavailable(target, schema, action);
        if (!row.getBoolean(1)) return row.getBoolean(4)
                ? new Check(target, schema, action, State.OBSERVED, "DATABASE_CREATE_GRANTED", null)
                : new Check(target, schema, action, State.BLOCKED, "DATABASE_CREATE_MISSING", "PROVISION_SCHEMA");
        return row.getBoolean(2) && row.getBoolean(3)
                ? new Check(target, schema, action, State.OBSERVED, "SCHEMA_USAGE_CREATE_GRANTED", null)
                : new Check(target, schema, action, State.BLOCKED, "SCHEMA_USAGE_CREATE_MISSING", "REVIEW_SCHEMA_GRANTS");
    }
}
