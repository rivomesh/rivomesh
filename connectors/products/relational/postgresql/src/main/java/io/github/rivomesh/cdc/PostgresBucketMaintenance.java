package io.github.rivomesh.cdc;

import io.github.rivomesh.PostgresqlTargetProtocol;
import io.github.rivomesh.api.JdbcBucketMaintenance;
import io.github.rivomesh.api.JdbcCrossDatabaseRoutes.Database;
import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;
import java.util.function.Consumer;

final class PostgresBucketMaintenance implements JdbcBucketMaintenance {
    static final PostgresBucketMaintenance INSTANCE = new PostgresBucketMaintenance();

    private PostgresBucketMaintenance() {}

    private static String qualified(Relation relation) {
        return PostgresqlTargetProtocol.quote(relation.schema()) + "." + PostgresqlTargetProtocol.quote(relation.name());
    }

    @Override
    public boolean supportsTopology(Operation operation, List<Database> catalogs) {
        if (operation == Operation.EXCHANGE)
            return catalogs.size() == 2 && !catalogs.get(0).systemId().equals(catalogs.get(1).systemId());
        return catalogs.size() == 4 && catalogs.stream().distinct().count() == 4
                && !catalogs.get(0).systemId().equals(catalogs.get(1).systemId())
                && catalogs.get(0).systemId().equals(catalogs.get(2).systemId())
                && catalogs.get(1).systemId().equals(catalogs.get(3).systemId());
    }

    @Override
    public void visitRows(Connection connection, Relation relation, String key, int limit, Consumer<Row> visitor)
            throws SQLException {
        try (var query = scanRows(connection, relation, key, limit); var rows = query.executeQuery()) {
            while (rows.next()) {
                long value = rows.getLong(1);
                Long rowKey = rows.wasNull() ? null : value;
                visitor.accept(new Row(rowKey, rows.getString(2)));
            }
        }
    }

    PreparedStatement scanRows(Connection connection, Relation relation, String key, int limit) throws SQLException {
        var column = PostgresqlTargetProtocol.quote(key);
        var query = connection.prepareStatement("SELECT " + column + ",to_jsonb(r)::text FROM " + qualified(relation)
                + " r ORDER BY " + column + " LIMIT " + limit);
        return page(query);
    }

    static PreparedStatement page(PreparedStatement query) throws SQLException {
        try {
            query.setFetchSize(64);
            return query;
        } catch (SQLException failure) {
            try { query.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    @Override
    public void replaceRows(Connection connection, Relation relation, List<String> images) throws SQLException {
        var destination = qualified(relation);
        try (var delete = connection.createStatement()) {
            delete.execute("DELETE FROM " + destination);
        }
        try (var insert = connection.prepareStatement("INSERT INTO " + destination
                + " SELECT (jsonb_populate_record(NULL::" + destination + ",?::jsonb)).*")) {
            for (var image : images) {
                insert.setString(1, image);
                insert.addBatch();
            }
            insert.executeBatch();
        }
    }

    @Override
    public void configure(Connection connection, Operation operation) throws SQLException {
        try (var sql = connection.createStatement()) {
            sql.execute("SET search_path=pg_catalog");
            if (operation == Operation.EXPANSION) sql.execute("SET statement_timeout='6s'");
            sql.execute("SET synchronous_commit=on");
        }
    }

    @Override
    public Participant inspectParticipant(Connection connection, int minimumPreparedTransactions) throws SQLException {
        try (var sql = connection.prepareStatement("""
                SELECT current_user=session_user AND current_setting('fsync')='on'
                         AND current_setting('full_page_writes')='on' AND current_setting('wal_level')<>'minimal'
                         AND current_setting('max_prepared_transactions')::int>=?,
                       current_user,(SELECT oid::text FROM pg_roles WHERE rolname=current_user)
                """)) {
            sql.setInt(1, minimumPreparedTransactions);
            try (var row = sql.executeQuery()) {
                return row.next() ? new Participant(row.getBoolean(1), row.getString(2), row.getString(3))
                        : new Participant(false, null, null);
            }
        }
    }

    @Override
    public void pin(Connection connection, Relation relation, Operation operation) throws SQLException {
        connection.setAutoCommit(false);
        try (var sql = connection.createStatement()) {
            sql.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ");
            if (operation == Operation.EXCHANGE) sql.execute("SET LOCAL search_path=pg_catalog");
            sql.execute("SET LOCAL row_security=off");
            if (operation == Operation.EXCHANGE) sql.execute("SET LOCAL statement_timeout='6s'");
            sql.execute("SET LOCAL lock_timeout='2s'");
            sql.execute("SET LOCAL TIME ZONE 'UTC'");
            sql.execute("SET LOCAL DateStyle='ISO, MDY'");
            if (operation == Operation.EXCHANGE) sql.execute("SET LOCAL synchronous_commit=on");
            sql.execute("LOCK TABLE ONLY " + qualified(relation) + " IN ACCESS EXCLUSIVE MODE NOWAIT");
        }
    }

    @Override
    public void reserveNamespace(Connection connection, String schema) throws SQLException {
        try (var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + PostgresqlTargetProtocol.quote(schema));
        }
    }

    @Override
    public boolean supportsBusinessRelation(Connection connection, Relation relation, String roleId) throws SQLException {
        try (var sql = connection.prepareStatement("""
                WITH relation AS (SELECT * FROM pg_class WHERE oid=?::regclass)
                SELECT (r.relowner=?::oid AND r.relpersistence='p'
                    AND NOT EXISTS (SELECT FROM pg_attribute a WHERE a.attrelid=r.oid AND a.attnum>0
                                    AND (a.attisdropped OR a.attgenerated<>'' OR a.attidentity<>'' OR a.atthasdef OR a.attndims<>0
                                         OR NOT (a.atttypid=ANY(ARRAY[
                                             'int2'::regtype,'int4'::regtype,'int8'::regtype,'bool'::regtype,
                                             'date'::regtype,'timestamp'::regtype,'timestamptz'::regtype,'time'::regtype
                                         ]::oid[])
                                         OR a.atttypid IN ('varchar'::regtype,'bpchar'::regtype) AND a.atttypmod BETWEEN 5 AND 1028
                                         OR a.atttypid='numeric'::regtype AND a.atttypmod>0)))
                    AND NOT EXISTS (SELECT FROM pg_event_trigger WHERE evtenabled<>'D')
                    AND NOT EXISTS (SELECT FROM pg_publication WHERE puballtables)
                    AND NOT EXISTS (SELECT FROM pg_publication_rel WHERE prrelid=r.oid)
                    AND NOT EXISTS (SELECT FROM pg_publication_namespace WHERE pnnspid=r.relnamespace))::text
                  FROM relation r
                """)) {
            sql.setString(1, qualified(relation));
            sql.setString(2, roleId);
            try (var row = sql.executeQuery()) {
                return row.next() && "true".equals(row.getString(1));
            }
        }
    }

    @Override
    public String transactionReceipt(Connection connection, Relation job, String task, String target, String ambiguityCode)
            throws SQLException {
        try (var sql = connection.prepareStatement("SELECT jsonb_build_array(transaction_id,transaction_hash)::text FROM "
                + qualified(job) + " WHERE pipeline_id=? AND subscription_id=?")) {
            sql.setString(1, task);
            sql.setString(2, target);
            try (var row = sql.executeQuery()) {
                if (!row.next()) return null;
                String identity = row.getString(1);
                if (row.next()) throw new IllegalStateException(ambiguityCode);
                return identity;
            }
        }
    }
}
