package io.github.rivomesh.cdc;

import io.github.rivomesh.Sql;

import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

/** Replaces a dedicated, primary-key-only hash parent inside its existing destination transaction. */
final class PostgresHashRekey {
    private static final int MAX_ROWS = 10_000;
    private static final long MAX_RELATION_BYTES = 64 * 1024 * 1024;
    private static final long MAX_ROWS_BYTES = 16 * 1024 * 1024;
    private static final int MAX_ROW_BYTES = 256 * 1024;
    private static final String EVIDENCE_COLUMN = "route_rekey_evidence";

    record Rows(int count, String sha256) {}
    record Physical(PostgresHashShards.Layout layout, List<String> indexOids, String attributes, Rows rows) {}
    record Applied(String approval, Physical before, Physical after) {}

    private PostgresHashRekey() {}

    static Physical observe(Connection connection, TableRouting.Destination parent, TableRouting.HashShards shards,
                            TableSchema table, PostgresHashShards.Layout layout) throws Exception {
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

    static Applied replace(Connection connection, TableRouting.Destination parent, TableRouting.HashShards candidate,
                           PostgresHashShards receipts, TableSchema table, Physical before, String approval) throws Exception {
        if (!table.primaryKey.contains(candidate.key())) throw refused("PRIMARY_KEY_REQUIRED");
        String shadow = "_rm_rekey_" + UUID.randomUUID().toString().replace("-", "");
        var replacementParent = new TableRouting.Destination(shadow, parent.table());
        var replacementLeaves = candidate.partitions().stream()
                .map(leaf -> new TableRouting.Destination(shadow, leaf.table())).toList();
        var replacementShards = new TableRouting.HashShards(candidate.key(), replacementLeaves);
        String names = table.columns.stream().map(column -> Sql.pg(column.name)).collect(Collectors.joining(","));
        try (var sql = connection.createStatement()) {
            sql.execute("SET LOCAL synchronous_commit=on");
            sql.execute("CREATE SCHEMA " + Sql.pg(shadow));
            sql.execute("CREATE TABLE " + qualified(replacementParent) + " (LIKE " + qualified(parent)
                    + " INCLUDING ALL) PARTITION BY HASH (" + Sql.pg(candidate.key()) + ")");
            PostgresHashShards.createLeaves(sql, replacementParent, replacementShards);
            int copied = sql.executeUpdate("INSERT INTO " + qualified(replacementParent) + " (" + names + ") SELECT "
                    + names + " FROM " + qualified(parent));
            if (copied != before.rows().count() || !before.rows().equals(rows(connection, replacementParent, table)))
                throw refused("ROWS_CHANGED");
            sql.execute("DROP TABLE " + qualified(parent) + " RESTRICT");
            sql.execute("ALTER TABLE " + qualified(replacementParent) + " SET SCHEMA " + Sql.pg(parent.namespace()));
            for (var leaf : replacementLeaves) sql.execute("ALTER TABLE " + qualified(leaf) + " SET SCHEMA " + Sql.pg(parent.namespace()));
            sql.execute("DROP SCHEMA " + Sql.pg(shadow) + " RESTRICT");
        }
        var layout = receipts.observe(connection, parent, candidate);
        var after = observe(connection, parent, candidate, table, layout);
        if (!before.rows().equals(after.rows()) || !before.attributes().equals(after.attributes())
                || !java.util.Collections.disjoint(before.layout().relationIds(), after.layout().relationIds())
                || !java.util.Collections.disjoint(before.indexOids(), after.indexOids())) throw refused("RELATION_CHANGED");
        receipts.updateLayoutReceipt(connection, table.id, before.layout(), layout);
        return new Applied(approval, before, after);
    }

    static void save(Connection connection, String layoutTable, String task, String target, String table, Applied proof) throws SQLException {
        String content = Codec.encode(proof);
        if (content.length() > 4096) throw refused("EVIDENCE_INVALID");
        try (var sql = connection.createStatement()) {
            sql.execute("ALTER TABLE " + layoutTable + " ADD COLUMN IF NOT EXISTS " + EVIDENCE_COLUMN + " VARCHAR(4096)");
        }
        if (Sql.execute(connection, "UPDATE " + layoutTable + " SET " + EVIDENCE_COLUMN
                + "=? WHERE pipeline_id=? AND subscription_id=? AND table_id=? AND layout_hash=?",
                content, task, target, table, proof.after().layout().hash()) != 1) throw refused("EVIDENCE_INVALID");
    }

    static void verify(Connection connection, String layoutTable, String task, String target, String table, Applied expected) throws SQLException {
        try (var query = connection.prepareStatement("SELECT pg_catalog.to_jsonb(r)->>'" + EVIDENCE_COLUMN + "' FROM " + layoutTable
                + " r WHERE pipeline_id=? AND subscription_id=? AND table_id=? AND layout_hash=? FOR UPDATE")) {
            query.setString(1, task);
            query.setString(2, target);
            query.setString(3, table);
            query.setString(4, expected.after().layout().hash());
            try (var rows = query.executeQuery()) {
                if (!rows.next() || !Codec.encode(expected).equals(rows.getString(1))) throw refused("EVIDENCE_INVALID");
            }
        }
    }

    private record Relation(String indexOid, String attributes) {}

    private static Relation relation(Connection connection, String oid, TableRouting.Destination name, List<String> key,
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
                        || !fields.equals(List.of((String[]) rows.getArray(4).getArray())) || name.table().length()>58)
                    throw refused("RELATION_PROFILE_UNSUPPORTED");
                return new Relation(rows.getString(1), Codec.sha256(Codec.encode(List.of(rows.getString(3), rows.getString(5), rows.getString(6)))));
            }
        }
    }

    private static void requireDependencies(Connection connection, PostgresHashShards.Layout layout) throws SQLException {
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

    private static Rows rows(Connection connection, TableRouting.Destination table, TableSchema schema) throws Exception {
        String fields = schema.columns.stream().map(column -> Sql.pg(column.name)).collect(Collectors.joining(","));
        String key = schema.primaryKey.stream().map(Sql::pg).collect(Collectors.joining(","));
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

    private static String qualified(TableRouting.Destination name) { return PostgresHashShards.qualified(name); }

    static IllegalStateException refused(String reason) { return new IllegalStateException("POSTGRES_REKEY_" + reason); }
}
