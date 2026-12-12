package io.github.rivomesh;

import io.github.rivomesh.api.JdbcWorkspaceWriteProvider;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider.Endpoint;
import io.github.rivomesh.cdc.Codec;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

/** Executes one approved PostgreSQL 17 change within a transaction on an explicitly bound plain table. */
public final class PostgresWorkspaceWriteProvider implements JdbcWorkspaceWriteProvider {
    private static final String CHECK_LOGIN = """
            SELECT current_database()::text = ? AND session_user::text = ? AND current_user = session_user
                AND current_setting('server_version_num')::int BETWEEN 170000 AND 179999
                AND current_setting('server_encoding') = 'UTF8'
                AND current_setting('transaction_read_only') = 'off'
                AND NOT pg_is_in_recovery()
                AND r.rolcanlogin AND NOT (r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolreplication OR r.rolbypassrls)
                AND NOT has_database_privilege(current_database(), 'CREATE,TEMP')
                AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_auth_members m WHERE m.member = r.oid)
                AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_namespace n WHERE has_schema_privilege(n.oid, 'CREATE'))
            FROM pg_catalog.pg_roles r WHERE r.rolname = session_user
            """;
    private static final String CHECK_TABLE = """
            SELECT d.oid::text, c.oid::text, c.relfilenode::text, a.attname::text, a.atttypid::int, key_att.attname::text,
                   a.attnum, a.attnotnull, a.atttypmod, a.attcollation, a.attstorage, a.attcompression,
                   c.relowner, pki.indexrelid, c.reltablespace, a.atthasmissing
            FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            JOIN pg_catalog.pg_database d ON d.datname = current_database()
            JOIN pg_catalog.pg_am am ON am.oid = c.relam
            JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid
            JOIN pg_catalog.pg_constraint pk ON pk.conrelid = c.oid AND pk.contype = 'p'
            JOIN pg_catalog.pg_index pki ON pki.indexrelid = pk.conindid AND pki.indrelid = c.oid
            JOIN pg_catalog.pg_attribute key_att ON key_att.attrelid = c.oid AND key_att.attnum = pki.indkey[0]
            JOIN pg_catalog.pg_class key_index ON key_index.oid = pki.indexrelid
            JOIN pg_catalog.pg_am key_am ON key_am.oid = key_index.relam
            JOIN pg_catalog.pg_opclass key_op ON key_op.oid = pki.indclass[0] AND key_op.opcintype = key_att.atttypid
            JOIN pg_catalog.pg_namespace key_ns ON key_ns.oid = key_op.opcnamespace
            WHERE n.nspname = ? AND c.relname = ? AND a.attnum > 0 AND NOT a.attisdropped
                AND c.relkind = 'r' AND c.relpersistence = 'p' AND am.amname = 'heap'
                AND NOT c.relrowsecurity AND NOT c.relhasrules AND NOT c.relispartition AND NOT c.relhassubclass
                AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhrelid = c.oid)
                AND NOT pk.condeferrable AND pki.indisprimary AND pki.indisvalid
                AND pki.indnkeyatts = 1 AND pki.indnatts = 1 AND key_am.amname = 'btree'
                AND key_ns.nspname = 'pg_catalog' AND key_op.opcname IN ('int4_ops', 'int8_ops')
                %s
                AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_trigger t WHERE t.tgrelid = c.oid)
                AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint k WHERE (k.conrelid = c.oid OR k.confrelid = c.oid) AND k.oid <> pk.oid)
                AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_index i WHERE i.indrelid = c.oid AND i.indexrelid <> pki.indexrelid)
                AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute col WHERE col.attrelid = c.oid
                    AND col.attnum > 0 AND NOT col.attisdropped
                    AND (col.atthasdef OR col.attgenerated <> '' OR col.attidentity <> ''))
                -- PostgreSQL's public pg_settings UPDATE permission can change only the session configuration.
                AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_class other WHERE other.oid <> c.oid
                    AND other.oid <> 'pg_catalog.pg_settings'::pg_catalog.regclass
                    AND other.relkind IN ('r','p','f','v','m')
                    AND (has_table_privilege(other.oid, 'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER,MAINTAIN')
                        OR has_any_column_privilege(other.oid, 'INSERT,UPDATE,REFERENCES')))
            ORDER BY a.attnum
            """;

    private static final String WRITER_POLICY = """
            AND c.relowner <> (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = session_user)
            AND has_table_privilege(c.oid, 'SELECT') AND has_table_privilege(c.oid, 'INSERT') AND has_table_privilege(c.oid, 'UPDATE')
            AND NOT has_table_privilege(c.oid, 'DELETE,TRUNCATE,REFERENCES,TRIGGER,MAINTAIN')
            AND NOT has_any_column_privilege(c.oid, 'REFERENCES')
            """;
    private static final String OWNER_POLICY = """
            AND c.relowner = (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = session_user)
            AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_class owned WHERE owned.relowner = c.relowner
                AND owned.oid <> c.oid AND owned.relkind IN ('r', 'p', 'f', 'v', 'm', 'S'))
            AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_proc routine WHERE routine.proowner = c.relowner)
            AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_event_trigger event WHERE event.evtenabled <> 'D')
            """;

    private final PostgresRestrictedQueryProvider connections = new PostgresRestrictedQueryProvider();

    @Override public String product() { return "POSTGRESQL"; }

    @Override public Identity inspect(Endpoint endpoint, Table spec, boolean ddl) {
        try (var connection = connections.open(endpoint)) {
            begin(connection);
            verifyLogin(connection, endpoint);
            verifyTable(connection, spec, ddl, null);
            lock(connection, spec, ddl);
            Identity identity = verifyTable(connection, spec, ddl, null);
            connection.rollback();
            return identity;
        } catch (SQLException error) {
            throw new Rejection(outcomeCode(error));
        }
    }

    @Override
    public Outcome execute(Endpoint endpoint, Table table, Identity identity, Column column, Change change,
                           BeforeCommit beforeCommit) {
        Connection connection = null;
        boolean commitRequested = false;
        var execution = new Execution();
        try {
            connection = connections.open(endpoint);
            begin(connection);
            boolean ddl = change.operation().ddl();
            if (ddl != (column != null)) throw rejected();
            verifyLogin(connection, endpoint);
            verifyIdentity(connection, table, identity, ddl);
            lock(connection, table, ddl);
            verifyIdentity(connection, table, identity, ddl);
            if (ddl) {
                addColumn(connection, table, identity, column, change, execution);
            } else {
                var mutation = mutation(table, change);
                try (var command = mutation.prepare(connection)) {
                    execution.mutation = mutation;
                    execution.affectedRows = command.executeUpdate();
                    if (execution.affectedRows != 1) throw conflict("WORKSPACE_WRITE_ROW_CHANGED");
                }
                verifyIdentity(connection, table, identity, false);
            }
            verifyLogin(connection, endpoint);
            beforeCommit.verify();
            commitRequested = true;
            connection.commit();
            return execution.outcome(State.COMMITTED, "WORKSPACE_WRITE_COMMITTED", null);
        } catch (SQLException failure) {
            if (commitRequested) return execution.outcome(State.OUTCOME_UNKNOWN, "WORKSPACE_WRITE_OUTCOME_UNKNOWN", failure.getSQLState());
            rollback(connection);
            return execution.outcome(State.ROLLED_BACK, outcomeCode(failure), failure.getSQLState());
        } catch (Rejection failure) {
            rollback(connection);
            return execution.outcome(State.ROLLED_BACK, approvedFailure(failure.getMessage()), null);
        } catch (SecurityException | NoSuchElementException | IllegalArgumentException | IOException failure) {
            rollback(connection);
            return execution.outcome(State.ROLLED_BACK, "WORKSPACE_WRITE_REAUTHORIZATION_FAILED", null);
        } finally {
            if (connection != null) try { connection.close(); } catch (SQLException ignored) { /* Terminal result is already known. */ }
        }
    }

    private static String approvedFailure(String code) {
        return switch (code) {
            case "WORKSPACE_WRITE_PROFILE_REJECTED", "WORKSPACE_WRITE_ROW_CHANGED", "WORKSPACE_WRITE_DESTINATION_CHANGED" -> code;
            default -> "WORKSPACE_WRITE_REAUTHORIZATION_FAILED";
        };
    }

    private static void begin(Connection connection) throws SQLException {
        connection.setNetworkTimeout(Runnable::run, 4000);
        connection.setAutoCommit(false);
        statement(connection, "SET TRANSACTION ISOLATION LEVEL READ COMMITTED");
        statement(connection, "SET LOCAL search_path TO pg_catalog");
        statement(connection, "SET LOCAL statement_timeout TO '3s'");
        statement(connection, "SET LOCAL lock_timeout TO '1s'");
        statement(connection, "SET LOCAL idle_in_transaction_session_timeout TO '8s'");
        statement(connection, "SET LOCAL row_security TO off");
    }

    private static void verifyLogin(Connection connection, Endpoint endpoint)
            throws SQLException {
        try (var check = prepare(connection, CHECK_LOGIN)) {
            check.setString(1, endpoint.database());
            check.setString(2, endpoint.login());
            try (var result = check.executeQuery()) {
                if (!result.next() || !result.getBoolean(1) || result.next()) throw rejected();
            }
        }
    }

    private static Identity verifyTable(Connection connection, Table spec, boolean ddl,
                                        String mustBeNullable) throws SQLException {
        String policy = ddl ? OWNER_POLICY : WRITER_POLICY;
        try (var check = prepare(connection, CHECK_TABLE.formatted(policy))) {
            check.setString(1, spec.schema());
            check.setString(2, spec.name());
            Identity relation = null;
            var columns = new HashMap<String, Integer>();
            var fingerprint = new StringBuilder();
            try (var result = check.executeQuery()) {
                while (result.next()) {
                    var identity = new Identity(result.getString(1), result.getString(2), result.getString(3), null);
                    String column = result.getString(4);
                    if (relation != null && !relation.samePhysicalTable(identity) || !spec.key().equals(result.getString(6))
                            || columns.put(column, result.getInt(5)) != null
                            || column.equals(mustBeNullable) && result.getBoolean(8)) throw rejected();
                    relation = identity;
                    for (int part = 4; part <= 16; part++) fingerprint.append(result.getString(part)).append('\t');
                    fingerprint.append('\n');
                }
            }
            if (relation == null || !oids(spec).equals(columns)) throw rejected();
            String hash = Codec.sha256(fingerprint.toString());
            return new Identity(relation.database(), relation.table(), relation.storage(), hash);
        }
    }

    private static void lock(Connection connection, Table spec, boolean ddl) throws SQLException {
        String mode = ddl ? "ACCESS EXCLUSIVE" : "SHARE ROW EXCLUSIVE";
        statement(connection, "LOCK TABLE ONLY " + qualified(spec) + " IN " + mode + " MODE NOWAIT");
    }

    private static void verifyIdentity(Connection connection, Table table, Identity identity, boolean ddl) throws SQLException {
        if (!verifyTable(connection, table, ddl, null).equals(identity)) {
            throw conflict("WORKSPACE_WRITE_DESTINATION_CHANGED");
        }
    }

    private static void addColumn(Connection connection, Table before, Identity identity, Column column,
                                  Change change, Execution execution) throws SQLException {
        if (!column.name().equals(change.key().textValue()) || change.values().size() != 1 || !change.expected().isEmpty()
                || !change.values().containsKey(column.name())
                || !column.type().name().equals(change.values().get(column.name()).textValue())) throw rejected();
        if (before.key().equals(column.name()) || before.fields().containsKey(column.name())) throw rejected();
        var fields = new LinkedHashMap<>(before.fields());
        fields.put(column.name(), column.type());
        var expected = new Table(before.schema(), before.name(), before.key(), before.keyType(), fields);
        var mutation = new Mutation("ALTER TABLE ONLY " + qualified(before) + " ADD COLUMN " + quote(column.name())
                + " pg_catalog." + nativeType(column.type()) + " NULL", List.of());
        try (var command = mutation.prepare(connection)) {
            execution.mutation = mutation;
            command.execute();
        }
        var after = verifyTable(connection, expected, true, column.name());
        if (!identity.samePhysicalTable(after)) throw conflict("WORKSPACE_WRITE_DESTINATION_CHANGED");
    }

    private static Mutation mutation(Table spec, Change change) {
        var columns = change.values().keySet().stream().sorted().toList();
        var bindings = new ArrayList<BoundValue>();
        String sql;
        if (change.operation() == Operation.INSERT) {
            var names = new ArrayList<String>();
            names.add(quote(spec.key()));
            bindings.add(new BoundValue(spec.keyType(), change.key()));
            for (String column : columns) {
                names.add(quote(column));
                bindings.add(new BoundValue(spec.fields().get(column), change.values().get(column)));
            }
            sql = "INSERT INTO " + qualified(spec) + " (" + String.join(", ", names) + ") VALUES ("
                    + String.join(", ", bindings.stream().map(value -> parameter(value.type())).toList()) + ")";
        } else {
            var assignments = new ArrayList<String>();
            List<String> predicates = new ArrayList<>();
            for (String column : columns) {
                Type type = spec.fields().get(column);
                assignments.add(quote(column) + " = " + parameter(type));
                bindings.add(new BoundValue(type, change.values().get(column)));
            }
            predicates.add("q." + quote(spec.key()) + " OPERATOR(pg_catalog.=) " + parameter(spec.keyType()));
            bindings.add(new BoundValue(spec.keyType(), change.key()));
            for (String column : columns) {
                Type type = spec.fields().get(column);
                String expression = "q." + quote(column);
                if (type == Type.TEXT) expression += " COLLATE pg_catalog.\"C\"";
                predicates.add(expression + " IS NOT DISTINCT FROM " + parameter(type));
                bindings.add(new BoundValue(type, change.expected().get(column)));
            }
            sql = "UPDATE ONLY " + qualified(spec) + " AS q SET " + String.join(", ", assignments)
                    + " WHERE " + String.join(" AND ", predicates);
        }
        return new Mutation(sql, List.copyOf(bindings));
    }

    private record Mutation(String sql, List<BoundValue> bindings) {
        PreparedStatement prepare(Connection connection) throws SQLException {
            var statement = PostgresWorkspaceWriteProvider.prepare(connection, sql);
            try {
                int ordinal = 1;
                for (BoundValue value : bindings) value.bind(statement, ordinal++);
                return statement;
            } catch (SQLException | RuntimeException failure) {
                statement.close();
                throw failure;
            }
        }
    }

    private static final class Execution {
        Mutation mutation;
        Integer affectedRows;

        Outcome outcome(State state, String code, String sqlState) {
            var statement = mutation == null ? null : new StatementEvidence(mutation.sql(),
                    mutation.bindings().stream().map(BoundValue::parameter).toList(), affectedRows, sqlState);
            return new Outcome(state, code, statement);
        }
    }

    private record BoundValue(Type type, JsonNode value) {
        Parameter parameter() {
            return new Parameter(type, value.isNull() ? null : value.asText());
        }

        void bind(PreparedStatement statement, int index) throws SQLException {
            if (value.isNull()) statement.setNull(index, Types.NULL);
            else switch (type) {
                case BOOLEAN -> statement.setBoolean(index, value.booleanValue());
                case INTEGER -> statement.setInt(index, value.intValue());
                case BIGINT -> statement.setLong(index, value.longValue());
                case TEXT -> statement.setString(index, value.textValue());
            }
        }
    }

    private static Map<String, Integer> oids(Table table) {
        var result = new HashMap<String, Integer>();
        result.put(table.key(), oid(table.keyType()));
        table.fields().forEach((name, type) -> result.put(name, oid(type)));
        return result;
    }

    private static int oid(Type type) {
        return switch (type) {
            case BOOLEAN -> 16;
            case INTEGER -> 23;
            case BIGINT -> 20;
            case TEXT -> 25;
        };
    }

    private static String nativeType(Type type) {
        return switch (type) {
            case BOOLEAN -> "bool";
            case INTEGER -> "int4";
            case BIGINT -> "int8";
            case TEXT -> "text";
        };
    }

    private static String parameter(Type type) { return "?::pg_catalog." + nativeType(type); }
    private static String qualified(Table table) { return quote(table.schema()) + "." + quote(table.name()); }
    private static String quote(String name) { return PostgresqlTargetProtocol.quote(name); }

    private static PreparedStatement prepare(Connection connection, String sql) throws SQLException {
        var statement = connection.prepareStatement(sql);
        statement.setQueryTimeout(3);
        return statement;
    }

    private static void statement(Connection connection, String sql) throws SQLException {
        try (var statement = prepare(connection, sql)) {
            statement.execute();
        }
    }

    private static void rollback(Connection connection) {
        if (connection != null) try { connection.rollback(); } catch (SQLException ignored) { /* Session close also aborts. */ }
    }

    private static String outcomeCode(SQLException error) {
        String state = error.getSQLState();
        if (state == null) return "WORKSPACE_WRITE_FAILED";
        return switch (state) {
            case "42501" -> "WORKSPACE_WRITE_PROFILE_REJECTED";
            case "23502", "23505" -> "WORKSPACE_WRITE_CONSTRAINT_FAILED";
            case "57014", "55P03" -> "WORKSPACE_WRITE_TIMEOUT";
            default -> "WORKSPACE_WRITE_FAILED";
        };
    }

    private static Rejection rejected() { return conflict("WORKSPACE_WRITE_PROFILE_REJECTED"); }
    private static Rejection conflict(String code) { return new Rejection(code); }
}
