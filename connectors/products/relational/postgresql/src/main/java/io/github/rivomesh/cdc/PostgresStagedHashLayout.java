package io.github.rivomesh.cdc;

import io.github.rivomesh.PostgresqlTargetProtocol;
import io.github.rivomesh.api.JdbcStagedHashLayout;
import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static io.github.rivomesh.cdc.PostgresHashPartitionStore.qualified;

/** PostgreSQL staged partition copies, physical identity and durable progress receipts. */
final class PostgresStagedHashLayout implements JdbcStagedHashLayout {
    static final PostgresStagedHashLayout INSTANCE = new PostgresStagedHashLayout();
    private static final Pattern DIRECT_URL = Pattern.compile(
            "jdbc:postgresql://([A-Za-z0-9.-]+(?::[0-9]{1,5})?)/([A-Za-z_][A-Za-z0-9_]{0,62})(\\?sslmode=(?:disable|require|verify-ca|verify-full))?");
    private static final String STAGE_FIELD = "route_staged_reshape";
    private static final String BOUND = "_rivomesh_stage_bound";
    private static final String RANGES = "copy_ranges";

    private PostgresStagedHashLayout() {}

    @Override
    public String guardUrl(String driver, String endpoint) {
        var match = DIRECT_URL.matcher(endpoint);
        if (!"org.postgresql.Driver".equals(driver) || !match.matches() || "postgres".equals(match.group(2)))
            throw refused("DEDICATED_DIRECT_DATABASE_REQUIRED");
        return "jdbc:postgresql://" + match.group(1) + "/postgres" + Objects.toString(match.group(3), "");
    }

    @Override
    public Map<String, String> connectionOptions() {
        return Map.of("connectTimeout", "5", "socketTimeout", "25");
    }

    @Override
    public void begin(Connection db) throws SQLException {
        db.setAutoCommit(false);
        try (var sql = db.createStatement()) {
            sql.execute("SET LOCAL search_path=pg_catalog");
            sql.execute("SET LOCAL lock_timeout='2s'");
            sql.execute("SET LOCAL statement_timeout='20s'");
            sql.execute("SET LOCAL synchronous_commit=on");
            sql.execute("SET LOCAL work_mem='8MB'");
            sql.execute("SET LOCAL TIME ZONE 'UTC'");
            sql.execute("SET LOCAL DateStyle='ISO, MDY'");
            sql.execute("SET LOCAL extra_float_digits=3");
        }
    }

    @Override
    public String progress(Connection db, ProgressKey key) throws SQLException {
        var sql = "SELECT pg_catalog.to_jsonb(r)->>? FROM " + qualified(key.receipts())
                + " r WHERE pipeline_id=? AND subscription_id=? AND table_id=? FOR UPDATE";
        try (var query = db.prepareStatement(sql)) {
            query.setString(1, STAGE_FIELD);
            query.setString(2, key.pipeline());
            query.setString(3, key.target());
            query.setString(4, key.table());
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw refused("STAGE_CHANGED");
                return rows.getString(1);
            }
        }
    }

    @Override
    public void setProgress(Connection db, ProgressKey key, String previous, String next) throws SQLException {
        String receipt = qualified(key.receipts());
        if (previous == null) PostgresTargetMaintenance.execute(db,
                "ALTER TABLE " + receipt + " ADD COLUMN IF NOT EXISTS " + STAGE_FIELD + " VARCHAR(4096)");
        if (PostgresTargetMaintenance.execute(db, "UPDATE " + receipt + " SET " + STAGE_FIELD + "=?"
                        + " WHERE pipeline_id=? AND subscription_id=? AND table_id=? AND " + STAGE_FIELD
                        + " IS NOT DISTINCT FROM ?", next, key.pipeline(), key.target(), key.table(), previous) != 1)
            throw refused("STAGE_CHANGED");
    }

    @Override
    public boolean stageExists(Connection db, String namespace) throws SQLException {
        return schemaOid(db, namespace) != null;
    }

    @Override
    public Stage createStage(Connection db, String namespace, Relation parent, String key, List<Relation> leaves)
            throws SQLException {
        String parentTable = qualified(parent);
        String column = PostgresqlTargetProtocol.quote(key);
        try (var sql = db.createStatement()) {
            sql.execute("CREATE SCHEMA " + PostgresqlTargetProtocol.quote(namespace));
            sql.execute("CREATE TABLE " + rangeTable(namespace) + " (number INTEGER PRIMARY KEY, evidence VARCHAR(512) NOT NULL)");
            for (int index = 0; index < leaves.size(); index++) {
                String leaf = qualified(leaves.get(index));
                sql.execute("CREATE TABLE " + leaf + " (LIKE " + parentTable + " INCLUDING ALL)");
                sql.execute("ALTER TABLE " + leaf + " ADD CONSTRAINT " + PostgresqlTargetProtocol.quote(BOUND)
                        + " CHECK (pg_catalog.satisfies_hash_partition(" + relationOid(db, parentTable, "p")
                        + "::pg_catalog.oid,4," + index + "," + column + "))");
            }
        }
        return stageIdentity(db, namespace, leaves);
    }

    @Override
    public Stage stageIdentity(Connection db, String namespace, List<Relation> leaves) throws SQLException {
        String oid = schemaOid(db, namespace);
        if (oid == null) throw refused("STAGE_CHANGED");
        var ids = new ArrayList<String>();
        for (var leaf : leaves) ids.add(relationOid(db, qualified(leaf), "r"));
        String receipts = relationOid(db, rangeTable(namespace), "r");
        var sealed = new ArrayList<>(ids);
        sealed.add(receipts);
        return new Stage(List.copyOf(ids), oid, receipts, PostgresRouteMaintenance.INSTANCE.objectFingerprint(db, sealed));
    }

    private static String schemaOid(Connection db, String namespace) throws SQLException {
        try (var query = db.prepareStatement("""
                SELECT oid::text, nspowner=(SELECT oid FROM pg_catalog.pg_roles WHERE rolname=current_user) AND nspacl IS NULL
                  FROM pg_catalog.pg_namespace WHERE nspname=?
                """)) {
            query.setString(1, namespace);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return null;
                if (!rows.getBoolean(2)) throw refused("STAGE_CHANGED");
                return rows.getString(1);
            }
        }
    }

    private static String relationOid(Connection db, String relation, String kind) throws SQLException {
        try (var query = db.prepareStatement("""
                SELECT c.oid::text FROM pg_catalog.pg_class c
                 WHERE c.oid=pg_catalog.to_regclass(?) AND c.relkind=?::"char" AND c.relpersistence='p'
                   AND c.relowner=(SELECT oid FROM pg_catalog.pg_roles WHERE rolname=current_user)
                   AND c.relacl IS NULL AND NOT c.relrowsecurity AND NOT c.relispartition
                   AND NOT EXISTS (SELECT FROM pg_catalog.pg_trigger t WHERE t.tgrelid=c.oid)
                """)) {
            query.setString(1, relation);
            query.setString(2, kind);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw refused("STAGE_CHANGED");
                return rows.getString(1);
            }
        }
    }

    @Override
    public void dropStage(Connection db, String namespace, List<Relation> leaves) throws SQLException {
        try (var sql = db.createStatement()) {
            sql.execute("DROP TABLE " + leaves.stream().map(PostgresHashPartitionStore::qualified)
                    .collect(Collectors.joining(",")) + "," + rangeTable(namespace) + " RESTRICT");
            sql.execute("DROP SCHEMA " + PostgresqlTargetProtocol.quote(namespace) + " RESTRICT");
        }
    }

    @Override
    public List<RangeReceipt> ranges(Connection db, String namespace, int limit) throws SQLException {
        var receipts = new ArrayList<RangeReceipt>();
        try (var sql = db.createStatement(); var rows = sql.executeQuery(
                "SELECT number,evidence FROM " + rangeTable(namespace) + " ORDER BY number LIMIT " + limit)) {
            while (rows.next()) receipts.add(new RangeReceipt(rows.getInt(1), rows.getString(2)));
        }
        return List.copyOf(receipts);
    }

    @Override
    public void appendRange(Connection db, String namespace, int index, String evidence) throws SQLException {
        if (PostgresTargetMaintenance.execute(db, "INSERT INTO " + rangeTable(namespace) + " VALUES (?,?)", index, evidence) != 1)
            throw refused("RANGE_RECEIPT_CHANGED");
    }

    @Override
    public void copy(Connection db, Relation parent, String key, List<String> columns, List<Relation> leaves,
                     Long after, long last) throws SQLException {
        String source = qualified(parent);
        String column = PostgresqlTargetProtocol.quote(key);
        String fields = columns.stream().map(PostgresqlTargetProtocol::quote).collect(Collectors.joining(","));
        String oid = relationOid(db, source, "p");
        for (int index = 0; index < leaves.size(); index++) {
            String sql = "INSERT INTO " + qualified(leaves.get(index)) + " (" + fields + ") SELECT " + fields
                    + " FROM " + source + " WHERE " + where(column, after, last) + " AND pg_catalog.satisfies_hash_partition("
                    + oid + "::pg_catalog.oid,4," + index + "," + column + ")";
            try (var query = db.prepareStatement(sql)) {
                bindBounds(query, after, last);
                query.executeUpdate();
            }
        }
    }

    @Override
    public Range observeRange(Connection db, List<Relation> source, String key, Long after, Long last,
                              int maxRows, long maxBytes, long maxRowBytes) throws SQLException {
        String column = PostgresqlTargetProtocol.quote(key);
        String sql = """
                WITH slice AS (
                    SELECT %s AS key, pg_catalog.convert_to(pg_catalog.to_jsonb(r)::text,'UTF8') AS value
                    FROM %s r WHERE %s ORDER BY %s LIMIT ?
                )
                SELECT max(key),count(*),COALESCE(sum(octet_length(value)),0),COALESCE(max(octet_length(value)),0),
                    pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(COALESCE(
                    pg_catalog.string_agg(pg_catalog.encode(pg_catalog.sha256(value),'hex'),'' ORDER BY key),''),'UTF8')),'hex')
                FROM slice
                """.formatted(column, source(source), where(column, after, last), column);
        try (var query = db.prepareStatement(sql)) {
            query.setInt(bindBounds(query, after, last), last == null ? maxRows : maxRows + 1);
            try (var rows = query.executeQuery()) {
                if (!rows.next() || rows.getLong(2) > maxRows || rows.getLong(3) > maxBytes
                        || rows.getLong(4) > maxRowBytes) throw refused("COPY_LIMIT");
                return new Range(rows.getLong(1), rows.getLong(2), rows.getLong(3), rows.getString(5));
            }
        }
    }

    @Override
    public boolean hasRowsAfter(Connection db, List<Relation> source, String key, Long after) throws SQLException {
        String column = PostgresqlTargetProtocol.quote(key);
        try (var query = db.prepareStatement("SELECT 1 FROM " + source(source)
                + " r WHERE " + where(column, after, null) + " LIMIT 1")) {
            bindBounds(query, after, null);
            try (var rows = query.executeQuery()) {
                return rows.next();
            }
        }
    }

    @Override
    public void publish(Connection db, String namespace, Relation parent, List<Relation> previous,
                        List<Relation> staged, List<Relation> next, VerifyLeaf verify) throws SQLException {
        String root = qualified(parent);
        try (var sql = db.createStatement()) {
            for (var leaf : previous) sql.execute("ALTER TABLE " + root + " DETACH PARTITION " + qualified(leaf));
            sql.execute("DROP TABLE " + previous.stream().map(PostgresHashPartitionStore::qualified)
                    .collect(Collectors.joining(",")) + " RESTRICT");
            for (int index = 0; index < staged.size(); index++) {
                var leaf = next.get(index);
                sql.execute("ALTER TABLE " + qualified(staged.get(index)) + " SET SCHEMA "
                        + PostgresqlTargetProtocol.quote(leaf.schema()));
                sql.execute("ALTER TABLE " + root + " ATTACH PARTITION " + qualified(leaf)
                        + " FOR VALUES WITH (MODULUS 4,REMAINDER " + index + ")");
                sql.execute("ALTER TABLE " + qualified(leaf) + " DROP CONSTRAINT " + PostgresqlTargetProtocol.quote(BOUND));
                verify.verify(leaf);
            }
            sql.execute("DROP TABLE " + rangeTable(namespace) + " RESTRICT");
            sql.execute("DROP SCHEMA " + PostgresqlTargetProtocol.quote(namespace) + " RESTRICT");
        }
    }

    private static String source(List<Relation> relations) {
        if (relations.size() == 1) return qualified(relations.getFirst());
        return "(" + relations.stream().map(relation -> "SELECT * FROM " + qualified(relation))
                .collect(Collectors.joining(" UNION ALL ")) + ")";
    }

    private static String rangeTable(String namespace) { return qualified(new Relation(namespace, RANGES)); }

    private static String where(String key, Long after, Long last) {
        if (after == null && last == null) return "TRUE";
        if (after == null) return key + "<=?";
        if (last == null) return key + ">?";
        return key + ">? AND " + key + "<=?";
    }

    private static int bindBounds(PreparedStatement query, Long after, Long last) throws SQLException {
        int next = 1;
        if (after != null) query.setLong(next++, after);
        if (last != null) query.setLong(next++, last);
        return next;
    }

    private static IllegalStateException refused(String reason) {
        return new IllegalStateException("POSTGRES_STAGED_RESHAPE_" + reason);
    }
}
