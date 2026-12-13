package io.github.rivomesh;

import io.github.rivomesh.api.JdbcWorkspaceWriteProvider;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider.Endpoint;
import io.github.rivomesh.cdc.Codec;
import org.postgresql.util.PSQLException;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import java.io.IOException;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

import static io.github.rivomesh.PgWorkspaceStatements.*;

/** Executes an approved PostgreSQL 17 change within a transaction on an explicitly bound plain table. */
public final class PostgresWorkspaceWriteProvider implements JdbcWorkspaceWriteProvider {
    private static final String CHECK_LOGIN = """
            SELECT current_database()::text = ? AND session_user::text = ? AND current_user = session_user
                AND current_setting('server_version_num')::int BETWEEN 170000 AND 179999
                AND current_setting('server_encoding') = 'UTF8'
                AND current_setting('transaction_read_only') = ?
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
            AND has_table_privilege(c.oid, 'DELETE') = ?
            AND NOT has_table_privilege(c.oid, 'TRUNCATE,REFERENCES,TRIGGER,MAINTAIN')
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
    public Outcome executeReviewedSql(Endpoint endpoint, String sql, BeforeCommit beforeCommit) {
        return PgWorkspaceStatements.executeReviewedSql(() -> connections.open(endpoint, false), sql, beforeCommit,
                PostgresWorkspaceWriteProvider::outcomeCode, PostgresWorkspaceWriteProvider::diagnostics);
    }

    @Override
    public Outcome execute(Endpoint endpoint, Table table, Identity identity, Column column, Change change,
                           BeforeCommit beforeCommit) {
        return executeChanges(endpoint, table, identity, column, List.of(change), beforeCommit);
    }

    @Override public boolean supportsBatch() { return true; }
    @Override public boolean supportsDelete() { return true; }

    @Override
    public Outcome executeBatch(Endpoint endpoint, Table table, Identity identity, List<Change> changes,
                                BeforeCommit beforeCommit) {
        if (changes.isEmpty() || changes.stream().anyMatch(change -> change.operation().ddl())) throw rejected();
        return executeChanges(endpoint, table, identity, null, changes, beforeCommit);
    }

    @Override public boolean supportsFilterPreview() { return true; }

    @Override public List<SelectedRow> previewFilter(Endpoint endpoint, Table table, Identity identity, Filter filter) {
        try (var connection = connections.open(endpoint)) {
            connection.setReadOnly(true);
            begin(connection);
            verifyLogin(connection, endpoint, true);
            verifyIdentity(connection, table, identity, false);
            statement(connection, "LOCK TABLE ONLY " + qualified(table) + " IN ACCESS SHARE MODE NOWAIT");
            verifyIdentity(connection, table, identity, false);
            List<SelectedRow> rows = selectRows(connection, table, filter);
            connection.rollback();
            return rows;
        } catch (SQLException failure) {
            throw conflict(outcomeCode(failure));
        }
    }

    private static List<SelectedRow> selectRows(Connection connection, Table table, Filter filter) throws SQLException {
        if (filter.predicates().isEmpty() || filter.fields().isEmpty()
                || !table.fields().keySet().containsAll(filter.fields())
                || !filter.fields().containsAll(filter.predicates().keySet())
                || filter.maxRows() < 1 || filter.maxRows() > 16
                || filter.maxTextCodePoints() < 1 || filter.maxTextCodePoints() > 128) throw rejected();
        var columns = new ArrayList<String>();
        columns.add("q." + quote(table.key()));
        for (String name : filter.fields()) {
            String column = "q." + quote(name);
            columns.add(table.fields().get(name) == Type.TEXT
                    ? "pg_catalog.left(" + column + ", " + (filter.maxTextCodePoints() + 1) + ")" : column);
        }
        var conditions = new ArrayList<String>();
        var bindings = new ArrayList<BoundValue>();
        filter.predicates().entrySet().stream().sorted(Map.Entry.comparingByKey()).forEach(entry -> {
            Type type = table.fields().get(entry.getKey());
            conditions.add(oldValuePredicate(entry.getKey(), type));
            bindings.add(new BoundValue(type, entry.getValue()));
        });
        String sql = "SELECT " + String.join(", ", columns) + " FROM ONLY " + qualified(table) + " AS q WHERE "
                + String.join(" AND ", conditions) + " ORDER BY " + columns.getFirst() + " LIMIT " + (filter.maxRows() + 1);
        try (var statement = new Mutation(sql, bindings).prepare(connection);
             var result = statement.executeQuery()) {
            var rows = new ArrayList<SelectedRow>();
            while (result.next()) {
                if (rows.size() == filter.maxRows()) throw conflict("WORKSPACE_WRITE_FILTER_TOO_MANY_ROWS");
                var old = new LinkedHashMap<String, JsonNode>();
                int index = 2;
                for (String name : filter.fields()) {
                    var value = columnValue(result, index++, table.fields().get(name));
                    if (value.isTextual() && value.textValue().codePointCount(0, value.textValue().length()) > filter.maxTextCodePoints())
                        throw conflict("WORKSPACE_WRITE_FILTER_VALUE_TOO_LARGE");
                    old.put(name, value);
                }
                rows.add(new SelectedRow(columnValue(result, 1, table.keyType()), old));
            }
            return List.copyOf(rows);
        }
    }

    private static JsonNode columnValue(ResultSet result, int index, Type type) throws SQLException {
        var nodes = JsonNodeFactory.instance;
        var value = switch (type) {
            case BOOLEAN -> nodes.booleanNode(result.getBoolean(index));
            case INTEGER -> nodes.numberNode(result.getInt(index));
            case BIGINT -> nodes.numberNode(result.getLong(index));
            case TEXT -> nodes.textNode(result.getString(index));
        };
        return result.wasNull() ? nodes.nullNode() : value;
    }

    private Outcome executeChanges(Endpoint endpoint, Table table, Identity identity, Column column,
                                   List<Change> changes, BeforeCommit beforeCommit) {
        Connection connection = null;
        boolean commitRequested = false;
        var execution = new Execution(changes.size() > 1);
        try {
            connection = connections.open(endpoint);
            begin(connection);
            boolean ddl = changes.getFirst().operation().ddl();
            if (ddl != (column != null)) throw rejected();
            verifyLogin(connection, endpoint);
            verifyIdentity(connection, table, identity, ddl);
            lock(connection, table, ddl);
            verifyIdentity(connection, table, identity, ddl);
            if (ddl) {
                addColumn(connection, table, identity, column, changes.getFirst(), execution);
            } else {
                for (Change change : changes) {
                    var mutation = mutation(table, change);
                    try (var command = mutation.prepare(connection)) {
                        execution.mutation = mutation;
                        execution.affectedRows = command.executeUpdate();
                        if (execution.affectedRows != 1) throw conflict("WORKSPACE_WRITE_ROW_CHANGED");
                        if (execution.multiple) execution.capture(null);
                    }
                }
                verifyIdentity(connection, table, identity, false);
            }
            verifyLogin(connection, endpoint);
            beforeCommit.verify();
            commitRequested = true;
            connection.commit();
            return execution.outcome(State.COMMITTED, "WORKSPACE_WRITE_COMMITTED", null);
        } catch (SQLException failure) {
            if (commitRequested) return execution.outcome(State.OUTCOME_UNKNOWN, "WORKSPACE_WRITE_OUTCOME_UNKNOWN", diagnostics(failure));
            rollback(connection);
            return execution.outcome(State.ROLLED_BACK, outcomeCode(failure), diagnostics(failure));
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

    private static void verifyLogin(Connection connection, Endpoint endpoint) throws SQLException {
        verifyLogin(connection, endpoint, false);
    }

    private static void verifyLogin(Connection connection, Endpoint endpoint, boolean readOnly) throws SQLException {
        try (var check = prepare(connection, CHECK_LOGIN)) {
            check.setString(1, endpoint.database());
            check.setString(2, endpoint.login());
            check.setString(3, readOnly ? "on" : "off");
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
            if (!ddl) check.setBoolean(3, spec.allowDelete());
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

    private static void statement(Connection connection, String sql) throws SQLException {
        try (var statement = prepare(connection, sql)) {
            statement.execute();
        }
    }

    private static void rollback(Connection connection) {
        if (connection != null) try { connection.rollback(); } catch (SQLException ignored) { /* Session close also aborts. */ }
    }

    private static SqlFailure diagnostics(SQLException failure) {
        var error = failure instanceof PSQLException postgres ? postgres.getServerErrorMessage() : null;
        if (error == null) return new SqlFailure(failure.getSQLState(), null, null, null, null, null);
        return new SqlFailure(failure.getSQLState(), error.getSchema(), error.getTable(), error.getColumn(), error.getConstraint(), error.getPosition());
    }

    private static String outcomeCode(SQLException error) {
        String state = error.getSQLState();
        if (state == null) return "WORKSPACE_WRITE_FAILED";
        if (state.startsWith("23")) return "WORKSPACE_WRITE_CONSTRAINT_FAILED";
        return switch (state) {
            case "42501" -> "WORKSPACE_WRITE_PROFILE_REJECTED";
            case "57014", "55P03" -> "WORKSPACE_WRITE_TIMEOUT";
            default -> "WORKSPACE_WRITE_FAILED";
        };
    }

    private static Rejection rejected() { return conflict("WORKSPACE_WRITE_PROFILE_REJECTED"); }
    private static Rejection conflict(String code) { return new Rejection(code); }
}
