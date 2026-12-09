package io.github.rivomesh.cdc;

import io.github.rivomesh.PostgresqlTargetProtocol;
import io.github.rivomesh.api.JdbcHashPartitions.Layout;
import io.github.rivomesh.api.JdbcHashPartitions.ReceiptScope;
import io.github.rivomesh.api.JdbcHashPartitions.Shards;
import io.github.rivomesh.api.JdbcHashRekey;
import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;

import static io.github.rivomesh.cdc.PostgresHashPartitionStore.qualified;

import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

/** Replaces a dedicated, primary-key-only hash parent inside its existing destination transaction. */
final class PostgresHashRekey implements JdbcHashRekey {
    static final PostgresHashRekey INSTANCE = new PostgresHashRekey();
    private static final PostgresHashPartitionStore STORE = PostgresHashPartitionStore.INSTANCE;
    private static final int MAX_ROWS = 10_000;
    private static final long MAX_RELATION_BYTES = 64 * 1024 * 1024;
    private static final long MAX_ROWS_BYTES = 16 * 1024 * 1024;
    private static final int MAX_ROW_BYTES = 256 * 1024;
    private static final String EVIDENCE_COLUMN = "route_rekey_evidence";

    private PostgresHashRekey() {}

    @Override public boolean supportsSource(String product) { return "MYSQL".equals(product); }

    @Override public boolean supportsRoute(RouteShape route) {
        return route.key() != null && Integer.valueOf(2).equals(route.partitions())
                && route.namespaces() == null && route.bucket() == null;
    }

    @Override
    public boolean supportsDriver(String driver) { return "org.postgresql.Driver".equals(driver); }

    @Override
    public Map<String, String> connectionOptions(String endpoint) {
        if (!endpoint.startsWith("jdbc:postgresql://")) throw refused("MAINTENANCE_DB_REQUIRED");
        return Map.of("connectTimeout", "5", "socketTimeout", "20");
    }

    @Override
    public void begin(Connection connection) throws SQLException {
        connection.setAutoCommit(false);
        try (var sql = connection.createStatement()) {
            sql.execute("SET LOCAL lock_timeout='2s'");
            sql.execute("SET LOCAL statement_timeout='15s'");
            sql.execute("SET LOCAL synchronous_commit=on");
        }
    }

    @Override
    public void lockParent(Connection connection, Relation parent) throws SQLException {
        try (var sql = connection.createStatement()) {
            sql.execute("LOCK TABLE " + qualified(parent) + " IN ACCESS EXCLUSIVE MODE NOWAIT");
        }
    }

    @Override public Physical observe(Connection connection, Relation parent, Shards shards,
                            TableSchema table, Layout layout) throws Exception {
        if (table.columns.size() > 64 || table.primaryKey.size() < 2 || !table.primaryKey.contains(shards.key()))
            throw refused("PRIMARY_KEY_REQUIRED");
        List<String> indexes = new ArrayList<>();
        String attributes = null;
        var fields = table.columns.stream().map(column -> column.name).toList();
        var names = new ArrayList<>(shards.partitions());
        names.addFirst(parent);
        for (int index = 0; index < names.size(); index++) {
            var relation = relation(connection, layout.relationIds().get(index), names.get(index), table.primaryKey, fields);
            if (attributes == null) attributes = relation.attributes();
            else if (!attributes.equals(relation.attributes())) throw refused("RELATION_PROFILE_UNSUPPORTED");
            indexes.add(relation.indexOid());
        }
        requireDependencies(connection, layout);
        return new Physical(layout, List.copyOf(indexes), attributes, rows(connection, parent, table));
    }

    @Override public Applied replace(Connection connection, ReceiptScope scope, Relation parent, Shards candidate,
                                     TableSchema table, Physical before, String approval) throws Exception {
        if (!table.primaryKey.contains(candidate.key())) throw refused("PRIMARY_KEY_REQUIRED");
        String shadow = "_rm_rekey_" + UUID.randomUUID().toString().replace("-", "");
        var replacementParent = new Relation(shadow, parent.name());
        var replacementLeaves = candidate.partitions().stream()
                .map(leaf -> new Relation(shadow, leaf.name())).toList();
        var replacementShards = new Shards(candidate.key(), replacementLeaves);
        String names = table.columns.stream().map(column -> PostgresqlTargetProtocol.quote(column.name)).collect(Collectors.joining(","));
        try (var sql = connection.createStatement()) {
            sql.execute("SET LOCAL synchronous_commit=on");
            sql.execute("CREATE SCHEMA " + PostgresqlTargetProtocol.quote(shadow));
            sql.execute("CREATE TABLE " + qualified(replacementParent) + " (LIKE " + qualified(parent)
                    + " INCLUDING ALL) PARTITION BY HASH (" + PostgresqlTargetProtocol.quote(candidate.key()) + ")");
            STORE.createLeaves(sql, replacementParent, replacementShards);
            int copied = sql.executeUpdate("INSERT INTO " + qualified(replacementParent) + " (" + names + ") SELECT "
                    + names + " FROM " + qualified(parent));
            if (copied != before.rows().count() || !before.rows().equals(rows(connection, replacementParent, table)))
                throw refused("ROWS_CHANGED");
            sql.execute("DROP TABLE " + qualified(parent) + " RESTRICT");
            sql.execute("ALTER TABLE " + qualified(replacementParent) + " SET SCHEMA " + PostgresqlTargetProtocol.quote(parent.schema()));
            for (var leaf : replacementLeaves) sql.execute("ALTER TABLE " + qualified(leaf) + " SET SCHEMA " + PostgresqlTargetProtocol.quote(parent.schema()));
            sql.execute("DROP SCHEMA " + PostgresqlTargetProtocol.quote(shadow) + " RESTRICT");
        }
        var layout = STORE.observe(connection, parent, candidate);
        var after = observe(connection, parent, candidate, table, layout);
        if (!before.rows().equals(after.rows()) || !before.attributes().equals(after.attributes())
                || !java.util.Collections.disjoint(before.layout().relationIds(), after.layout().relationIds())
                || !java.util.Collections.disjoint(before.indexOids(), after.indexOids())) throw refused("RELATION_CHANGED");
        STORE.updateLayoutReceipt(connection, scope, table.id, before.layout(), layout);
        return new Applied(approval, before, after);
    }

    @Override public void save(Connection connection, ReceiptScope scope, String table, Applied proof) throws SQLException {
        String layoutTable = qualified(scope.table());
        String content = Codec.encode(proof);
        if (content.length() > 4096) throw refused("EVIDENCE_INVALID");
        try (var sql = connection.createStatement()) {
            sql.execute("ALTER TABLE " + layoutTable + " ADD COLUMN IF NOT EXISTS " + EVIDENCE_COLUMN + " VARCHAR(4096)");
        }
        try (var update = connection.prepareStatement("UPDATE " + layoutTable + " SET " + EVIDENCE_COLUMN
                + "=? WHERE pipeline_id=? AND subscription_id=? AND table_id=? AND layout_hash=?")) {
            update.setString(1, content);
            update.setString(2, scope.pipeline());
            update.setString(3, scope.subscription());
            update.setString(4, table);
            update.setString(5, proof.after().layout().hash());
            if (update.executeUpdate() != 1) throw refused("EVIDENCE_INVALID");
        }
    }

    @Override public void verify(Connection connection, ReceiptScope scope, String table, Applied expected) throws SQLException {
        String layoutTable = qualified(scope.table());
        try (var query = connection.prepareStatement("SELECT pg_catalog.to_jsonb(r)->>'" + EVIDENCE_COLUMN + "' FROM " + layoutTable
                + " r WHERE pipeline_id=? AND subscription_id=? AND table_id=? AND layout_hash=? FOR UPDATE")) {
            query.setString(1, scope.pipeline());
            query.setString(2, scope.subscription());
            query.setString(3, table);
            query.setString(4, expected.after().layout().hash());
            try (var rows = query.executeQuery()) {
                if (!rows.next() || !Codec.encode(expected).equals(rows.getString(1))) throw refused("EVIDENCE_INVALID");
            }
        }
    }

    private record RelationShape(String indexOid, String attributes) {}

    private static RelationShape relation(Connection connection, String oid, Relation name, List<String> key,
                                     List<String> fields) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT p.oid::text,
                    (SELECT pg_catalog.array_agg(a.attname::text ORDER BY columns.ordinality)
                       FROM pg_catalog.unnest(k.conkey) WITH ORDINALITY columns(number,ordinality)
                       JOIN pg_catalog.pg_attribute a ON a.attrelid=t.oid AND a.attnum=columns.number),
                    (SELECT pg_catalog.jsonb_agg(pg_catalog.jsonb_build_array(a.attname,a.atttypid,a.atttypmod,a.attnotnull,a.attcollation,
                                                                            a.attstorage,a.attcompression,a.attstattarget)
                                               ORDER BY a.attnum)::text
                       FROM pg_catalog.pg_attribute a WHERE a.attrelid=t.oid AND a.attnum>0),
                    (SELECT pg_catalog.array_agg(a.attname::text ORDER BY a.attnum)
                       FROM pg_catalog.pg_attribute a WHERE a.attrelid=t.oid AND a.attnum>0),
                    i.indclass::text,i.indcollation::text
                FROM pg_catalog.pg_class t
                JOIN pg_catalog.pg_constraint k ON k.conrelid=t.oid AND k.contype='p'
                JOIN pg_catalog.pg_class p ON p.oid=k.conindid
                JOIN pg_catalog.pg_index i ON i.indexrelid=p.oid
                WHERE t.oid=?::oid AND p.relname=t.relname||'_pkey'
                  AND t.relowner=(SELECT oid FROM pg_catalog.pg_roles WHERE rolname=current_user)
                  AND t.relacl IS NULL AND t.reloptions IS NULL AND t.reltablespace=0 AND t.relreplident='d'
                  AND NOT (t.relrowsecurity OR t.relforcerowsecurity OR t.relhasrules OR t.relhastriggers)
                  AND p.reloptions IS NULL AND p.reltablespace=0 AND i.indisvalid AND i.indisready AND i.indislive
                  AND NOT (i.indisclustered OR i.indisreplident)
                  AND NOT (k.condeferrable OR k.condeferred) AND NOT EXISTS (SELECT FROM pg_catalog.unnest(i.indoption) o WHERE o<>0)
                  AND i.indnatts=i.indnkeyatts AND i.indexprs IS NULL AND i.indpred IS NULL
                  AND NOT EXISTS (SELECT FROM pg_catalog.pg_index extra WHERE extra.indrelid=t.oid AND extra.indexrelid<>p.oid)
                  AND NOT EXISTS (SELECT FROM pg_catalog.pg_constraint extra WHERE extra.conrelid=t.oid AND extra.oid<>k.oid)
                  AND NOT EXISTS (SELECT FROM pg_catalog.pg_attribute a WHERE a.attrelid=t.oid AND a.attnum>0
                                  AND (a.attisdropped OR a.atthasdef OR a.atthasmissing OR a.attgenerated<>'' OR a.attidentity<>''
                                      OR a.attacl IS NOT NULL OR a.attndims<>0 OR a.atttypid NOT IN (
                                          'pg_catalog.int8'::regtype,'pg_catalog.bool'::regtype,'pg_catalog.date'::regtype,
                                          'pg_catalog.varchar'::regtype,'pg_catalog.numeric'::regtype)
                                      OR a.atttypid='pg_catalog.varchar'::regtype AND a.atttypmod NOT BETWEEN 5 AND 1028
                                      OR a.atttypid='pg_catalog.numeric'::regtype AND a.atttypmod<=0
                                      OR EXISTS(SELECT FROM pg_catalog.unnest(a.attoptions) x WHERE x !~ '^pg_attver=[0-9]+$')))
                """)) {
            query.setString(1, oid);
            try (var rows = query.executeQuery()) {
                if (!rows.next() || !key.equals(List.of((String[]) rows.getArray(2).getArray()))
                        || !fields.equals(List.of((String[]) rows.getArray(4).getArray())) || name.name().length()>58)
                    throw refused("RELATION_PROFILE_UNSUPPORTED");
                return new RelationShape(rows.getString(1), Codec.sha256(Codec.encode(List.of(rows.getString(3), rows.getString(5), rows.getString(6)))));
            }
        }
    }

    private static void requireDependencies(Connection connection, Layout layout) throws SQLException {
        try (var query = connection.prepareStatement("""
                WITH watched AS (SELECT pg_catalog.unnest(?::oid[]) AS id),
                     indexed AS (SELECT indexrelid id FROM pg_catalog.pg_index WHERE indrelid IN (SELECT id FROM watched)),
                     constraints AS (SELECT oid id FROM pg_catalog.pg_constraint WHERE conrelid IN (SELECT id FROM watched))
                SELECT NOT EXISTS (SELECT FROM pg_catalog.pg_event_trigger WHERE evtenabled<>'D')
                  AND NOT EXISTS (SELECT FROM pg_catalog.pg_publication WHERE puballtables)
                  AND NOT EXISTS (SELECT FROM pg_catalog.pg_publication_rel WHERE prrelid IN (SELECT id FROM watched))
                  AND NOT EXISTS (SELECT FROM pg_catalog.pg_publication_namespace p JOIN pg_catalog.pg_class t ON t.relnamespace=p.pnnspid
                                  WHERE t.oid IN (SELECT id FROM watched))
                  AND NOT EXISTS (SELECT FROM pg_catalog.pg_constraint k WHERE k.contype='f' AND k.confrelid IN (SELECT id FROM watched))
                  AND NOT EXISTS (SELECT FROM pg_catalog.pg_depend d WHERE d.refclassid='pg_catalog.pg_class'::regclass
                                  AND d.refobjid IN (SELECT id FROM watched) AND d.classid IN
                                      ('pg_catalog.pg_rewrite'::regclass,'pg_catalog.pg_policy'::regclass,'pg_catalog.pg_statistic_ext'::regclass))
                  AND NOT EXISTS (SELECT FROM pg_catalog.pg_description d
                                  WHERE (d.classoid='pg_catalog.pg_class'::regclass AND d.objoid IN (SELECT id FROM watched UNION ALL SELECT id FROM indexed))
                                     OR (d.classoid='pg_catalog.pg_constraint'::regclass AND d.objoid IN (SELECT id FROM constraints)))
                  AND NOT EXISTS (SELECT FROM pg_catalog.pg_seclabel d WHERE d.classoid='pg_catalog.pg_class'::regclass
                                  AND d.objoid IN (SELECT id FROM watched UNION ALL SELECT id FROM indexed)),
                  (SELECT pg_catalog.sum(pg_catalog.pg_total_relation_size(id)) FROM watched) <= ?
                """)) {
            query.setString(1, "{" + String.join(",", layout.relationIds()) + "}");
            query.setLong(2, MAX_RELATION_BYTES);
            try (var rows = query.executeQuery()) {
                if (!rows.next() || !rows.getBoolean(1)) throw refused("DEPENDENCY_UNSUPPORTED");
                if (!rows.getBoolean(2)) throw refused("COPY_LIMIT");
            }
        }
    }

    private static Rows rows(Connection connection, Relation table, TableSchema schema) throws Exception {
        String fields = schema.columns.stream().map(column -> PostgresqlTargetProtocol.quote(column.name)).collect(Collectors.joining(","));
        String key = schema.primaryKey.stream().map(PostgresqlTargetProtocol::quote).collect(Collectors.joining(","));
        var digest = MessageDigest.getInstance("SHA-256");
        int count = 0;
        long bytes = 0;
        try (var query = connection.prepareStatement("SELECT pg_catalog.convert_to(pg_catalog.row_to_json(r)::text,'UTF8') FROM (SELECT "
                + fields + " FROM " + qualified(table) + " ORDER BY " + key + " LIMIT " + (MAX_ROWS + 1) + ") r")) {
            query.setFetchSize(128);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    byte[] value = rows.getBytes(1);
                    bytes += value.length;
                    if (++count > MAX_ROWS || bytes > MAX_ROWS_BYTES || value.length > MAX_ROW_BYTES) throw refused("COPY_LIMIT");
                    digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(value.length).array());
                    digest.update(value);
                }
            }
        }
        return new Rows(count, HexFormat.of().formatHex(digest.digest()));
    }

    private static IllegalStateException refused(String reason) { return new IllegalStateException("POSTGRES_REKEY_" + reason); }
}
