package io.github.rivomesh;

import io.github.rivomesh.api.JdbcWorkspaceWriteProvider;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider.Endpoint;
import io.github.rivomesh.cdc.Codec;
import org.postgresql.util.PSQLException;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.NoSuchElementException;

import static io.github.rivomesh.PgWorkspaceStatements.*;

/** PG transactional writer. Grid-only products cannot execute reviewed text or DDL through this provider. */
public abstract class PgWorkspaceWriter implements JdbcWorkspaceWriteProvider {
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
                   c.relowner, pki.indexrelid, c.reltablespace, a.atthasmissing,
                   (SELECT string_agg(ix.indexrelid::text, ',' ORDER BY ix.indexrelid)
                    FROM pg_catalog.pg_index ix WHERE ix.indrelid=c.oid AND ix.indexrelid<>pki.indexrelid)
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
                AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_index i WHERE i.indrelid = c.oid AND i.indexrelid <> pki.indexrelid %s)
                AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute col WHERE col.attrelid = c.oid
                    AND col.attnum > 0 AND NOT col.attisdropped
                    AND (col.atthasdef OR col.attgenerated <> '' OR col.attidentity <> ''))
                %s
            ORDER BY a.attnum
            """;

    // Only simple single-column built-in btree indexes. No expression, predicate or user-defined opclass.
    private static final String GRID_INDEX = """
            AND NOT (i.indisvalid AND i.indisready AND i.indislive AND NOT i.indisunique
                AND i.indnatts=1 AND i.indnkeyatts=1 AND i.indkey[0]>0 AND i.indpred IS NULL AND i.indexprs IS NULL
                AND EXISTS (SELECT 1 FROM pg_catalog.pg_class idx
                    JOIN pg_catalog.pg_am am ON am.oid=idx.relam
                    JOIN pg_catalog.pg_opclass op ON op.opcmethod=am.oid AND op.oid=i.indclass[0]
                    WHERE idx.oid=i.indexrelid AND am.amname='btree' AND op.oid<16384
                      AND op.opcname IN ('int4_ops','int8_ops','text_ops')))
            """;
    private static final String ISOLATED_ACCOUNT = """
                -- PostgreSQL's public pg_settings UPDATE permission can change only the session configuration.
                AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_class other WHERE other.oid <> c.oid
                    AND other.oid <> 'pg_catalog.pg_settings'::pg_catalog.regclass
                    AND other.relkind IN ('r','p','f','v','m')
                    AND (has_table_privilege(other.oid, 'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER,MAINTAIN')
                        OR has_any_column_privilege(other.oid, 'INSERT,UPDATE,REFERENCES')))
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

    private final PgRestrictedQuery connections;
    private final String gridPolicy;

    @FunctionalInterface
    interface TransactionConnection { Connection open(Endpoint endpoint) throws SQLException; }
    private final TransactionConnection transactions;

    PgWorkspaceWriter(PgRestrictedQuery connections, String gridPolicy, TransactionConnection transactions) {
        this.connections = connections;
        this.gridPolicy = gridPolicy;
        this.transactions = transactions == null ? connections::open : transactions;
    }

    @Override public final boolean gridOnly() { return gridPolicy != null; }
    @Override public final boolean supportsDdl() { return !gridOnly(); }

    @Override public Identity inspect(Endpoint endpoint, Table spec, boolean ddl) {
        if (gridOnly()) throw rejected();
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
        if (gridOnly()) throw rejected();
        return PgWorkspaceStatements.executeReviewedSql(() -> connections.open(endpoint, false), sql, beforeCommit,
                PgWorkspaceStatements::outcomeCode, PgWorkspaceWriter::diagnostics);
    }

    @Override
    public Outcome execute(Endpoint endpoint, Table table, Identity identity, Column column, Change change,
                           BeforeCommit beforeCommit) {
        return executeChanges(endpoint, table, identity, column, List.of(change), beforeCommit, false);
    }

    @Override public boolean supportsBatch() { return true; }
    @Override public boolean supportsDelete() { return true; }

    @Override
    public Outcome executeBatch(Endpoint endpoint, Table table, Identity identity, List<Change> changes,
                                BeforeCommit beforeCommit) {
        if (changes.isEmpty() || changes.stream().anyMatch(change -> change.operation().ddl())) throw rejected();
        return executeChanges(endpoint, table, identity, null, changes, beforeCommit, false);
    }

    @Override
    public Outcome executeGrid(Endpoint endpoint, Table table, Identity identity, List<Change> changes,
                               BeforeCommit beforeCommit) {
        if (identity == null || changes.isEmpty() || changes.stream().anyMatch(c -> c.operation().ddl())) throw rejected();
        return executeChanges(endpoint, table, identity, null, changes, beforeCommit, true);
    }

    private Outcome executeChanges(Endpoint endpoint, Table table, Identity identity, Column column,
                                   List<Change> changes, BeforeCommit beforeCommit, boolean grid) {
        if (!grid && gridOnly()) throw rejected();
        Connection connection = null;
        boolean commitRequested = false;
        var execution = new Execution(changes.size() > 1);
        try {
            connection = transactions.open(endpoint);
            begin(connection);
            boolean ddl = changes.getFirst().operation().ddl();
            if (ddl != (column != null)) throw rejected();
            if (!grid) verifyLogin(connection, endpoint);
            verifyIdentity(connection, table, identity, ddl, grid, null);
            if (grid) statement(connection, "LOCK TABLE ONLY " + qualified(table) + " IN ROW EXCLUSIVE MODE NOWAIT");
            else lock(connection, table, ddl);
            var casts = new java.util.HashMap<String,String>();
            verifyIdentity(connection, table, identity, ddl, grid, casts);
            if (ddl) {
                addColumn(connection, table, identity, column, changes.getFirst(), execution);
            } else {
                for (Change change : changes) {
                    if (grid) execution.applyGrid(connection, table, change, casts);
                    else execution.apply(connection, table, change);
                }
                verifyIdentity(connection, table, identity, false, grid, null);
            }
            if (!grid) verifyLogin(connection, endpoint);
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
        beginRestricted(connection);
        statement(connection, "SET LOCAL lock_timeout TO '1s'");
        statement(connection, "SET LOCAL idle_in_transaction_session_timeout TO '8s'");
        statement(connection, "SET LOCAL row_security TO off");
    }

    private static void verifyLogin(Connection connection, Endpoint endpoint) throws SQLException {
        try (var check = prepare(connection, CHECK_LOGIN)) {
            check.setString(1, endpoint.database());
            check.setString(2, endpoint.login());
            try (var result = check.executeQuery()) {
                if (!result.next() || !result.getBoolean(1) || result.next()) throw rejected();
            }
        }
    }

    private Identity verifyTable(Connection connection, Table spec, boolean ddl,
                                        String mustBeNullable) throws SQLException {
        return verifyTable(connection, spec, ddl, mustBeNullable, false);
    }

    Identity gridIdentity(Connection connection, Table spec) throws SQLException {
        return verifyTable(connection, spec, false, null, true);
    }

    private Identity verifyTable(Connection connection, Table spec, boolean ddl,
                                        String mustBeNullable, boolean grid) throws SQLException {
        return verifyTable(connection, spec, ddl, mustBeNullable, grid, null);
    }

    private Identity verifyTable(Connection connection, Table spec, boolean ddl,
                                        String mustBeNullable, boolean grid, java.util.Map<String,String> casts) throws SQLException {
        String policy = grid ? (gridOnly() ? gridPolicy : "") : ddl ? OWNER_POLICY : WRITER_POLICY;
        try (var check = prepare(connection, CHECK_TABLE.formatted(policy, grid ? GRID_INDEX : "", grid ? "" : ISOLATED_ACCOUNT))) {
            check.setString(1, spec.schema());
            check.setString(2, spec.name());
            if (!ddl && !grid) check.setBoolean(3, spec.allowDelete());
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
                    for (int part = 4; part <= (grid ? 17 : 16); part++) fingerprint.append(result.getString(part)).append('\t');
                    fingerprint.append('\n');
                }
            }
            if (grid) columns.replaceAll((name, oid) -> PgGridType.binding(name,oid,casts));
            if (relation == null || !oids(spec).equals(columns)) throw rejected();
            String hash = Codec.sha256(fingerprint.toString());
            return new Identity(relation.database(), relation.table(), relation.storage(), hash);
        }
    }

    private static void lock(Connection connection, Table spec, boolean ddl) throws SQLException {
        String mode = ddl ? "ACCESS EXCLUSIVE" : "SHARE ROW EXCLUSIVE";
        statement(connection, "LOCK TABLE ONLY " + qualified(spec) + " IN " + mode + " MODE NOWAIT");
    }

    private void verifyIdentity(Connection connection, Table table, Identity identity, boolean ddl, boolean grid, java.util.Map<String,String> casts) throws SQLException {
        if (!verifyTable(connection, table, ddl, null, grid, casts).equals(identity)) {
            throw conflict("WORKSPACE_WRITE_DESTINATION_CHANGED");
        }
    }

    private void addColumn(Connection connection, Table before, Identity identity, Column column,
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

    private static SqlFailure diagnostics(SQLException failure) {
        var error = failure instanceof PSQLException postgres ? postgres.getServerErrorMessage() : null;
        if (error == null) return new SqlFailure(failure.getSQLState(), null, null, null, null, null);
        return new SqlFailure(failure.getSQLState(), error.getSchema(), error.getTable(), error.getColumn(), error.getConstraint(), error.getPosition());
    }

    private static Rejection conflict(String code) { return new Rejection(code); }
}
