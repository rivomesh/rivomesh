package io.github.rivomesh;

import io.github.rivomesh.api.JdbcWorkspaceWriteProvider;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider.Endpoint;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.gaussdb.jdbc.util.PSQLException;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.NoSuchElementException;

import static io.github.rivomesh.PgWorkspaceStatements.*;

/** Approved DML on a plain Astore table in an openGauss PostgreSQL-compatibility database. */
public final class OpenGaussWorkspaceWriteProvider implements JdbcWorkspaceWriteProvider {
    private static final String CHECK_SERVER = """
            SELECT pg_catalog.version() LIKE '(openGauss 7.0.0-RC3 build %',
                   pg_catalog.current_setting('sql_compatibility') = 'PG',
                   pg_catalog.current_setting('server_encoding') = 'UTF8',
                   NOT pg_catalog.pg_is_in_recovery()
            """;
    private static final String CHECK_LOGIN = """
            SELECT pg_catalog.current_database()::pg_catalog.text = ?
               AND session_user::pg_catalog.text = ? AND current_user = session_user
               AND pg_catalog.current_setting('transaction_read_only') = 'off'
               AND pg_catalog.current_setting('session_replication_role') = 'origin'
               AND r.rolcanlogin AND NOT (r.rolsuper OR r.rolsystemadmin OR r.rolcreaterole OR r.rolcreatedb
                   OR r.rolreplication OR r.rolauditadmin OR r.rolmonitoradmin OR r.roloperatoradmin
                   OR r.rolpolicyadmin OR r.rolcatupdate)
               AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_auth_members m WHERE m.member = r.oid)
               AND NOT pg_catalog.has_database_privilege(pg_catalog.current_database(), 'CREATE,TEMP')
               AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_namespace n WHERE pg_catalog.has_schema_privilege(n.oid, 'CREATE'))
            FROM pg_catalog.pg_roles r WHERE r.rolname = session_user
            """;
    private static final String CHECK_TABLE = """
            SELECT d.oid::pg_catalog.text, c.oid::pg_catalog.text, c.relfilenode::pg_catalog.text,
                   a.attname::pg_catalog.text, a.atttypid::pg_catalog.int4, key_att.attname::pg_catalog.text,
                   a.attnum, a.attnotnull, a.atttypmod, a.attcollation, a.attstorage, a.attcmprmode,
                   c.relowner, i.indexrelid, c.reltablespace, c.reloptions
            FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            JOIN pg_catalog.pg_database d ON d.datname = pg_catalog.current_database()
            JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid
            JOIN pg_catalog.pg_constraint pk ON pk.conrelid = c.oid AND pk.contype = 'p'
            JOIN pg_catalog.pg_index i ON i.indexrelid = pk.conindid AND i.indrelid = c.oid
            JOIN pg_catalog.pg_attribute key_att ON key_att.attrelid = c.oid AND key_att.attnum = i.indkey[0]
            JOIN pg_catalog.pg_class key_index ON key_index.oid = i.indexrelid
            JOIN pg_catalog.pg_am key_am ON key_am.oid = key_index.relam
            JOIN pg_catalog.pg_opclass key_op ON key_op.oid = i.indclass[0] AND key_op.opcintype = key_att.atttypid
            JOIN pg_catalog.pg_namespace key_ns ON key_ns.oid = key_op.opcnamespace
            WHERE n.nspname = ? AND c.relname = ? AND a.attnum > 0 AND NOT a.attisdropped
              AND (n.oid >= 16384 OR n.nspname = 'public') AND c.oid >= 16384
              AND n.nspname !~ '^(pg_|dbe_)' AND n.nspname NOT IN ('information_schema','sys','blockchain')
              AND NOT n.nspblockchain AND n.in_redistribution = 'n'
              AND c.relkind = 'r' AND c.relpersistence = 'p' AND c.parttype = 'n'
              AND c.relfilenode <> 0 AND NOT c.relisshared AND NOT c.relhasoids
              AND NOT c.relhasrules AND NOT c.relhassubclass
              AND c.reloptions @> ARRAY['orientation=row','storage_type=astore']::pg_catalog.text[]
              AND NOT COALESCE('enable_rowsecurity=true' = ANY(c.reloptions), false)
              AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_rlspolicy p WHERE p.polrelid = c.oid)
              AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits h WHERE h.inhrelid = c.oid OR h.inhparent = c.oid)
              AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_trigger t WHERE t.tgrelid = c.oid)
              AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_attrdef def WHERE def.adrelid = c.oid)
              AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint k
                              WHERE (k.conrelid = c.oid OR k.confrelid = c.oid) AND k.oid <> pk.oid)
              AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_index extra WHERE extra.indrelid = c.oid AND extra.indexrelid <> i.indexrelid)
              AND NOT pk.condeferrable AND NOT pk.consoft AND pk.convalidated AND i.indisprimary AND i.indisunique
              AND i.indisusable AND i.indisvalid AND i.indisready AND i.indimmediate
              AND i.indnkeyatts = 1 AND i.indnatts = 1 AND key_am.amname = 'btree'
              AND key_ns.nspname = 'pg_catalog' AND key_op.opcname IN ('int4_ops','int8_ops')
              %s
            ORDER BY a.attnum
            """;
    private static final String ISOLATED_LOGIN = """
              AND c.relowner <> (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = session_user)
              AND pg_catalog.has_schema_privilege(n.oid, 'USAGE')
              AND pg_catalog.has_table_privilege(c.oid, 'SELECT')
              AND pg_catalog.has_table_privilege(c.oid, 'INSERT')
              AND pg_catalog.has_table_privilege(c.oid, 'UPDATE')
              AND pg_catalog.has_table_privilege(c.oid, 'DELETE') = ?
              AND NOT pg_catalog.has_table_privilege(c.oid, 'TRUNCATE,REFERENCES,TRIGGER,ALTER,DROP,INDEX,VACUUM')
              AND NOT pg_catalog.has_any_column_privilege(c.oid, 'REFERENCES')
              AND NOT EXISTS (
                  SELECT 1 FROM pg_catalog.pg_class other
                  WHERE other.oid <> c.oid AND other.oid <> 'pg_catalog.pg_settings'::pg_catalog.regclass
                    AND other.relkind IN ('r','p','f','v','m','S')
                    AND pg_catalog.has_schema_privilege(other.relnamespace, 'USAGE')
                    AND (pg_catalog.has_table_privilege(other.oid, 'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER,ALTER,DROP,INDEX,VACUUM')
                      OR pg_catalog.has_any_column_privilege(other.oid, 'INSERT,UPDATE,REFERENCES'))
              )
            """;

    private final OpenGaussRestrictedQueryProvider connections = new OpenGaussRestrictedQueryProvider();

    @Override public String product() { return "OPENGAUSS"; }
    @Override public boolean supportsBatch() { return true; }
    @Override public boolean supportsDelete() { return true; }
    @Override public boolean supportsDdl() { return false; }

    @Override public Identity inspect(Endpoint endpoint, Table table, boolean ddl) {
        if (ddl) throw new Rejection("WORKSPACE_WRITE_DDL_UNAVAILABLE");
        try (var connection = connections.open(endpoint)) {
            beginRestricted(connection);
            verifySession(connection, endpoint);
            var identity = verifyTable(connection, table);
            lock(connection, table);
            verifyIdentity(connection, table, identity, false, null);
            connection.rollback();
            return identity;
        } catch (SQLException failure) {
            throw new Rejection(openGaussOutcomeCode(failure));
        }
    }

    @Override
    public Outcome executeReviewedSql(Endpoint endpoint, String sql, BeforeCommit beforeCommit) {
        return PgWorkspaceStatements.executeReviewedSql(() -> connections.open(endpoint), sql, beforeCommit,
                OpenGaussWorkspaceWriteProvider::openGaussOutcomeCode, OpenGaussWorkspaceWriteProvider::diagnostics);
    }

    @Override public Outcome execute(Endpoint endpoint, Table table, Identity identity, Column ddlColumn,
                                     Change change, BeforeCommit beforeCommit) {
        if (ddlColumn != null) throw new Rejection("WORKSPACE_WRITE_DDL_UNAVAILABLE");
        return executeBatch(endpoint, table, identity, List.of(change), beforeCommit);
    }

    @Override public Outcome executeBatch(Endpoint endpoint, Table table, Identity identity, List<Change> changes,
                                          BeforeCommit beforeCommit) {
        return apply(endpoint,table,identity,changes,beforeCommit,false);
    }

    @Override public Outcome executeGrid(Endpoint endpoint, Table table, Identity identity, List<Change> changes,
                                         BeforeCommit beforeCommit) {
        return apply(endpoint,table,identity,changes,beforeCommit,true);
    }

    private Outcome apply(Endpoint endpoint, Table table, Identity identity, List<Change> changes,
                          BeforeCommit beforeCommit, boolean grid) {
        if (changes.isEmpty() || changes.size() > 16 || changes.stream().anyMatch(change -> change.operation().ddl()))
            throw rejected();
        Connection connection = null;
        boolean committing = false;
        var execution = new Execution(changes.size() > 1);
        try {
            connection = connections.open(endpoint);
            beginRestricted(connection);
            if (grid) verifyServer(connection);
            else verifySession(connection, endpoint);
            verifyIdentity(connection, table, identity, grid, null);
            lock(connection, table);
            var casts = new java.util.HashMap<String,String>();
            verifyIdentity(connection, table, identity, grid, casts);
            for (var change : changes) {
                if (grid) execution.applyGrid(connection, table, change, casts);
                else execution.apply(connection, table, change);
            }
            verifyIdentity(connection, table, identity, grid, null);
            if (grid) verifyServer(connection);
            else verifySession(connection, endpoint);
            beforeCommit.verify();
            committing = true;
            connection.commit();
            return execution.outcome(State.COMMITTED, "WORKSPACE_WRITE_COMMITTED", null);
        } catch (SQLException failure) {
            if (committing) return execution.outcome(State.OUTCOME_UNKNOWN, "WORKSPACE_WRITE_OUTCOME_UNKNOWN", diagnostics(failure));
            return execution.outcome(State.ROLLED_BACK, openGaussOutcomeCode(failure), diagnostics(failure));
        } catch (Rejection failure) {
            String code = switch (failure.getMessage()) {
                case "WORKSPACE_WRITE_PROFILE_REJECTED", "WORKSPACE_WRITE_ROW_CHANGED",
                        "WORKSPACE_WRITE_DESTINATION_CHANGED", "WORKSPACE_WRITE_SERVER_PROFILE_UNSUPPORTED" -> failure.getMessage();
                default -> "WORKSPACE_WRITE_REAUTHORIZATION_FAILED";
            };
            return execution.outcome(State.ROLLED_BACK, code, null);
        } catch (IOException | SecurityException | NoSuchElementException | IllegalArgumentException failure) {
            return execution.outcome(State.ROLLED_BACK, "WORKSPACE_WRITE_REAUTHORIZATION_FAILED", null);
        } finally {
            if (connection != null) {
                if (!committing) rollback(connection);
                try { connection.close(); } catch (SQLException ignored) { /* Preserve the database outcome. */ }
            }
        }
    }

    private static void verifyServer(Connection connection) throws SQLException {
        try (var statement = prepare(connection, CHECK_SERVER); var result = statement.executeQuery()) {
            if (!result.next() || !result.getBoolean(1) || !result.getBoolean(2)
                    || !result.getBoolean(3) || !result.getBoolean(4))
                throw new Rejection("WORKSPACE_WRITE_SERVER_PROFILE_UNSUPPORTED");
        }
    }

    private static void verifySession(Connection connection, Endpoint endpoint) throws SQLException {
        verifyServer(connection);
        try (var statement = prepare(connection, CHECK_LOGIN)) {
            statement.setString(1, endpoint.database());
            statement.setString(2, endpoint.login());
            try (var result = statement.executeQuery()) {
                if (!result.next() || !result.getBoolean(1) || result.next()) throw rejected();
            }
        }
    }

    private static Identity verifyTable(Connection connection, Table table) throws SQLException {
        return verifyTable(connection,table,false);
    }

    static Identity gridIdentity(Connection connection, Table table) throws SQLException {
        verifyServer(connection);
        return verifyTable(connection,table,true);
    }

    private static Identity verifyTable(Connection connection, Table table, boolean grid) throws SQLException {
        return verifyTable(connection, table, grid, null);
    }

    private static Identity verifyTable(Connection connection, Table table, boolean grid, java.util.Map<String,String> casts) throws SQLException {
        try (var statement = prepare(connection, CHECK_TABLE.formatted(grid ? "" : ISOLATED_LOGIN))) {
            statement.setString(1, table.schema());
            statement.setString(2, table.name());
            if (!grid) statement.setBoolean(3, table.allowDelete());
            try (var result = statement.executeQuery()) {
                Identity relation = null;
                var columns = new HashMap<String, Integer>();
                var fingerprint = new StringBuilder();
                while (result.next()) {
                    var current = new Identity(result.getString(1), result.getString(2), result.getString(3), null);
                    if (relation != null && !relation.samePhysicalTable(current)
                            || !table.key().equals(result.getString(6))
                            || columns.put(result.getString(4), result.getInt(5)) != null) throw rejected();
                    relation = current;
                    for (int index = 4; index <= 16; index++) fingerprint.append(result.getString(index)).append('\t');
                    fingerprint.append('\n');
                }
                if (grid) columns.replaceAll((name, oid) -> PgGridType.binding(name,oid,casts));
                if (relation == null || !oids(table).equals(columns)) throw rejected();
                return new Identity(relation.database(), relation.table(), relation.storage(), Codec.sha256(fingerprint.toString()));
            }
        }
    }

    private static void verifyIdentity(Connection connection, Table table, Identity identity, boolean grid, java.util.Map<String,String> casts) throws SQLException {
        if (!verifyTable(connection, table, grid, casts).equals(identity)) throw new Rejection("WORKSPACE_WRITE_DESTINATION_CHANGED");
    }

    private static void lock(Connection connection, Table table) throws SQLException {
        statement(connection, "LOCK TABLE ONLY " + qualified(table) + " IN SHARE ROW EXCLUSIVE MODE NOWAIT");
    }

    private static SqlFailure diagnostics(SQLException failure) {
        var error = failure instanceof PSQLException postgres ? postgres.getServerErrorMessage() : null;
        if (error == null) return new SqlFailure(failure.getSQLState(), null, null, null, null, null);
        return new SqlFailure(failure.getSQLState(), null, null, null, null, error.getPosition());
    }

    private static String openGaussOutcomeCode(SQLException failure) {
        return "55P04".equals(failure.getSQLState()) ? "WORKSPACE_WRITE_TIMEOUT" : outcomeCode(failure);
    }
}
