package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.NoSuchElementException;

/** Executes one approved PostgreSQL 17 change within a transaction on an explicitly bound plain table. */
final class PostgresWorkspaceWriter {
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

    enum State { COMMITTED, ROLLED_BACK, OUTCOME_UNKNOWN }
    record Outcome(State state, String code) {}
    record Identity(String database, String table, String storage, String fingerprint) {
        boolean samePhysicalTable(Identity other) {
            return database.equals(other.database) && table.equals(other.table) && storage.equals(other.storage);
        }
    }

    @FunctionalInterface
    interface Check {
        void verify() throws IOException;
    }

    private final Path trustedRoot;

    PostgresWorkspaceWriter(Path trustedRoot) {
        this.trustedRoot = trustedRoot.toAbsolutePath().normalize();
    }

    Identity inspect(ConnectionQueryProfiles.Address address, String login, String credential,
                     WorkspaceWrites.TableSpec spec) {
        return inspect(address, login, credential, spec, false);
    }

    Identity inspect(ConnectionQueryProfiles.Address address, String login, String credential,
                     WorkspaceWrites.TableSpec spec, boolean ddl) {
        try (var connection = open(address, login, credential)) {
            begin(connection);
            verifyLogin(connection, address, login);
            verifyTable(connection, spec, ddl, null);
            lock(connection, spec, ddl);
            Identity identity = verifyTable(connection, spec, ddl, null);
            connection.rollback();
            return identity;
        } catch (SQLException error) {
            throw new TaskService.Conflict(outcomeCode(error));
        }
    }

    Outcome execute(ConnectionQueryProfiles.Address address, WorkspaceWrites.Profile profile, WorkspaceWrites.Change change,
                    Check beforeCommit) {
        Connection connection = null;
        boolean commitRequested = false;
        try {
            connection = open(address, profile.login(), profile.credential());
            begin(connection);
            boolean ddl = change.operation().ddl();
            if (ddl != (profile.ddlColumn() != null)) throw rejected();
            verifyLogin(connection, address, profile.login());
            verifyIdentity(connection, profile, ddl);
            lock(connection, profile.table(), ddl);
            verifyIdentity(connection, profile, ddl);
            if (ddl) {
                addColumn(connection, profile, change);
            } else {
                try (var mutation = mutation(connection, profile.table(), change)) {
                    if (mutation.executeUpdate() != 1) throw conflict("WORKSPACE_WRITE_ROW_CHANGED");
                }
                verifyIdentity(connection, profile, false);
            }
            verifyLogin(connection, address, profile.login());
            beforeCommit.verify();
            commitRequested = true;
            connection.commit();
            return new Outcome(State.COMMITTED, "WORKSPACE_WRITE_COMMITTED");
        } catch (SQLException failure) {
            if (commitRequested) return new Outcome(State.OUTCOME_UNKNOWN, "WORKSPACE_WRITE_OUTCOME_UNKNOWN");
            rollback(connection);
            return new Outcome(State.ROLLED_BACK, outcomeCode(failure));
        } catch (TaskService.Conflict failure) {
            rollback(connection);
            return new Outcome(State.ROLLED_BACK, approvedFailure(failure.getMessage()));
        } catch (SecurityException | NoSuchElementException | IllegalArgumentException | IOException failure) {
            rollback(connection);
            return new Outcome(State.ROLLED_BACK, "WORKSPACE_WRITE_REAUTHORIZATION_FAILED");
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

    private Connection open(ConnectionQueryProfiles.Address address, String login, String credential) throws SQLException {
        return PostgresQueryProfile.openTls(address.host(), address.port(), address.database(), login, credential,
                trustedRoot.toString(), "rivomesh-workspace-write");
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

    private static void verifyLogin(Connection connection, ConnectionQueryProfiles.Address address, String login)
            throws SQLException {
        try (var check = prepare(connection, CHECK_LOGIN)) {
            check.setString(1, address.database());
            check.setString(2, login);
            try (var result = check.executeQuery()) {
                if (!result.next() || !result.getBoolean(1) || result.next()) throw rejected();
            }
        }
    }

    private static Identity verifyTable(Connection connection, WorkspaceWrites.TableSpec spec, boolean ddl,
                                        String mustBeNullable) throws SQLException {
        String policy = ddl ? OWNER_POLICY : WRITER_POLICY;
        try (var check = prepare(connection, CHECK_TABLE.formatted(policy))) {
            check.setString(1, spec.name().schema());
            check.setString(2, spec.name().name());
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
            if (relation == null || !spec.oids().equals(columns)) throw rejected();
            String hash = ConfigurationDocuments.hash(fingerprint.toString().getBytes(StandardCharsets.UTF_8));
            return new Identity(relation.database(), relation.table(), relation.storage(), hash);
        }
    }

    private static void lock(Connection connection, WorkspaceWrites.TableSpec spec, boolean ddl) throws SQLException {
        String mode = ddl ? "ACCESS EXCLUSIVE" : "SHARE ROW EXCLUSIVE";
        statement(connection, "LOCK TABLE ONLY " + spec.name().qualified() + " IN " + mode + " MODE NOWAIT");
    }

    private static void verifyIdentity(Connection connection, WorkspaceWrites.Profile profile, boolean ddl) throws SQLException {
        if (!verifyTable(connection, profile.table(), ddl, null).equals(profile.identity())) {
            throw conflict("WORKSPACE_WRITE_DESTINATION_CHANGED");
        }
    }

    private static void addColumn(Connection connection, WorkspaceWrites.Profile profile, WorkspaceWrites.Change change) throws SQLException {
        var column = profile.ddlColumn();
        if (!column.name().equals(change.key().textValue()) || change.values().size() != 1 || !change.expected().isEmpty()
                || !change.values().containsKey(column.name())
                || !column.type().name().equals(change.values().get(column.name()).textValue())) throw rejected();
        var before = profile.table();
        if (before.key().equals(column.name()) || before.fields().containsKey(column.name())) throw rejected();
        var fields = new LinkedHashMap<>(before.fields());
        fields.put(column.name(), column.type());
        var expected = new WorkspaceWrites.TableSpec(before.name(), before.key(), before.keyType(), fields);
        statement(connection, "ALTER TABLE ONLY " + before.name().qualified() + " ADD COLUMN " + quote(column.name())
                + " pg_catalog." + column.type().postgresName() + " NULL");
        var after = verifyTable(connection, expected, true, column.name());
        if (!profile.identity().samePhysicalTable(after)) throw conflict("WORKSPACE_WRITE_DESTINATION_CHANGED");
    }

    private static PreparedStatement mutation(Connection connection, WorkspaceWrites.TableSpec spec, WorkspaceWrites.Change change)
            throws SQLException {
        var columns = change.values().keySet().stream().sorted().toList();
        var bindings = new ArrayList<BoundValue>();
        String sql;
        if (change.operation() == WorkspaceWrites.Operation.INSERT) {
            var names = new ArrayList<String>();
            names.add(quote(spec.key()));
            bindings.add(new BoundValue(spec.keyType(), change.key()));
            for (String column : columns) {
                names.add(quote(column));
                bindings.add(new BoundValue(spec.fields().get(column), change.values().get(column)));
            }
            sql = "INSERT INTO " + spec.name().qualified() + " (" + String.join(", ", names) + ") VALUES ("
                    + String.join(", ", bindings.stream().map(value -> parameter(value.type())).toList()) + ")";
        } else {
            var assignments = new ArrayList<String>();
            List<String> predicates = new ArrayList<>();
            for (String column : columns) {
                BoundedSelect.Type type = spec.fields().get(column);
                assignments.add(quote(column) + " = " + parameter(type));
                bindings.add(new BoundValue(type, change.values().get(column)));
            }
            predicates.add("q." + quote(spec.key()) + " OPERATOR(pg_catalog.=) " + parameter(spec.keyType()));
            bindings.add(new BoundValue(spec.keyType(), change.key()));
            for (String column : columns) {
                BoundedSelect.Type type = spec.fields().get(column);
                String expression = "q." + quote(column);
                if (type == BoundedSelect.Type.TEXT) expression += " COLLATE pg_catalog.\"C\"";
                predicates.add(expression + " IS NOT DISTINCT FROM " + parameter(type));
                bindings.add(new BoundValue(type, change.expected().get(column)));
            }
            sql = "UPDATE ONLY " + spec.name().qualified() + " AS q SET " + String.join(", ", assignments)
                    + " WHERE " + String.join(" AND ", predicates);
        }
        var statement = prepare(connection, sql);
        try {
            int ordinal = 1;
            for (BoundValue value : bindings) value.bind(statement, ordinal++);
            return statement;
        } catch (SQLException | RuntimeException failure) {
            statement.close();
            throw failure;
        }
    }

    private record BoundValue(BoundedSelect.Type type, JsonNode value) {
        void bind(PreparedStatement statement, int index) throws SQLException {
            if (value.isNull()) statement.setNull(index, Types.NULL);
            else type.bind(statement, index, WorkspaceWrites.value(value));
        }
    }

    private static String parameter(BoundedSelect.Type type) { return "?::pg_catalog." + type.postgresName(); }
    private static String quote(String name) { return "\"" + name + "\""; }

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

    private static TaskService.Conflict rejected() { return conflict("WORKSPACE_WRITE_PROFILE_REJECTED"); }
    private static TaskService.Conflict conflict(String code) { return new TaskService.Conflict(code); }
}
