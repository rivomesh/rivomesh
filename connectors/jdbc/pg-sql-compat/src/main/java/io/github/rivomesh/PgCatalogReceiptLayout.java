package io.github.rivomesh;

import io.github.rivomesh.api.JdbcOwnershipLayout;
import io.github.rivomesh.api.JdbcReceiptLayout;
import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Consumer;
import java.util.stream.Collectors;

/** Catalog operations of the shared PostgreSQL-wire receipt layout, including compatible databases. */
public final class PgCatalogReceiptLayout implements JdbcReceiptLayout {
    private static final Names NAMES = new Names(PgWireReceiptSchema.LEGACY_RECEIPT_PREFIX,
            PgWireReceiptSchema.CURRENT_RECEIPT_PREFIX, PgWireReceiptSchema.RECEIPT_TABLES,
            "job", "writer_handoff", JdbcOwnershipLayout.LEGACY_TABLE, JdbcOwnershipLayout.CURRENT_TABLE);

    private final boolean compatibleCatalog;
    private final String rowSecurity;
    private final boolean configureLockTimeout;

    public PgCatalogReceiptLayout(boolean compatibleCatalog, boolean configureLockTimeout) {
        this.compatibleCatalog = compatibleCatalog;
        this.rowSecurity = PostgresRelationCatalog.rowSecurity(compatibleCatalog);
        this.configureLockTimeout = configureLockTimeout;
    }

    @Override
    public Names names() {
        return NAMES;
    }

    @Override
    public String relationName(Relation relation) {
        return qualified(relation.schema(), relation.name());
    }

    @Override
    public void renameOwnership(Connection db, Relation owner, long oid, String renamed) throws SQLException {
        rename(db, owner, oid, owner.name() + "_", renamed + "_", renamed, NAMES.legacyOwnership() + "_");
    }

    @Override
    public void configure(Connection db) throws SQLException {
        try (var sql = db.createStatement()) {
            if (configureLockTimeout)
                sql.execute(compatibleCatalog ? "SET LOCAL lockwait_timeout='5s'" : "SET LOCAL lock_timeout='5s'");
            sql.execute("SET LOCAL statement_timeout='30s'");
        }
    }

    @Override
    public void requireCurrentLayout(Connection db, String schema) throws SQLException {
        PgWireReceiptSchema.requireCurrentLayout(db, schema);
    }

    @Override
    public void requireReleasedWriter(Connection db, String schema) throws SQLException {
        try (var query = db.prepareStatement("""
                SELECT 1 FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid=p.pronamespace
                WHERE n.nspname=? AND p.proname IN (?,?) AND p.pronargs=0
                """)) {
            query.setString(1, schema);
            query.setString(2, PgWireReceiptSchema.LEGACY_WRITE_WITNESS);
            query.setString(3, PgWireReceiptSchema.CURRENT_WRITE_WITNESS);
            try (var rows = query.executeQuery()) {
                if (rows.next()) throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_RELEASE_TARGET_WRITER_REQUIRED");
            }
        }
    }

    @Override
    public void requireNoWriterHandoff(Connection db, Relation handoff) throws SQLException {
        try (var query = db.createStatement();
             var rows = query.executeQuery("SELECT 1 FROM " + qualified(handoff.schema(), handoff.name())
                     + " WHERE phase='TARGET_WRITER' LIMIT 1")) {
            if (rows.next()) throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_RELEASE_TARGET_WRITER_REQUIRED");
        }
    }

    @Override
    public void subscriptions(Connection db, Relation job, Consumer<SubscriptionReceipt> consume) throws SQLException {
        try (var query = db.createStatement();
             var rows = query.executeQuery("SELECT pipeline_id,subscription_id,fingerprint,generation,epoch,stream_seq FROM "
                     + qualified(job.schema(), job.name()))) {
            while (rows.next()) consume.accept(subscriptionRow(rows, rows.getString(1), rows.getString(2), 3, null));
        }
    }

    @Override
    public SubscriptionReceipt subscription(Connection db, Relation job, String pipeline, String target) throws SQLException {
        try (var query = db.prepareStatement("""
                SELECT fingerprint,generation,epoch,stream_seq,%s
                FROM %s j WHERE pipeline_id=? AND subscription_id=?
                """.formatted(rowJson("j"), qualified(job.schema(), job.name())))) {
            query.setString(1, pipeline);
            query.setString(2, target);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_SUBSCRIPTION_MISSING");
                var receipt = subscriptionRow(rows, pipeline, target, 1, rows.getString(5));
                if (rows.next()) throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_IDENTITY_MISMATCH");
                return receipt;
            }
        }
    }

    private static SubscriptionReceipt subscriptionRow(ResultSet row, String pipeline, String target, int column,
                                                        String serialized) throws SQLException {
        String fingerprint = row.getString(column);
        String generation = row.getString(column + 1);
        long epoch = row.getLong(column + 2);
        Long recordedEpoch = row.wasNull() ? null : epoch;
        long sequence = row.getLong(column + 3);
        return new SubscriptionReceipt(pipeline, target, fingerprint, generation, recordedEpoch,
                row.wasNull() ? null : sequence, serialized);
    }

    @Override
    public void ownershipRows(Connection db, Relation owner, Consumer<OwnershipReceipt> consume) throws SQLException {
        try (var query = db.createStatement()) {
            query.setFetchSize(256);
            try (var rows = query.executeQuery("""
                    SELECT pipeline_id,subscription_id,generation,%s
                    FROM %s o ORDER BY table_name COLLATE "C"
                    """.formatted(rowJson("o"), qualified(owner.schema(), owner.name())))) {
                while (rows.next())
                    consume.accept(new OwnershipReceipt(rows.getString(1), rows.getString(2), rows.getString(3), rows.getString(4)));
            }
        }
    }

    @Override
    public long ownership(Connection db, String schema, String expected, String conflicting) throws SQLException {
        try (var query = db.prepareStatement("""
                SELECT c.oid,c.relname,c.relkind,c.relpersistence,%s
                FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname=? AND c.relname IN (?,?)
                """.formatted(rowSecurity))) {
            query.setString(1, schema);
            query.setString(2, expected);
            query.setString(3, conflicting);
            long oid = 0;
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    if (conflicting.equals(rows.getString(2)))
                        throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_NAME_COLLISION");
                    if (!"r".equals(rows.getString(3)) || !"p".equals(rows.getString(4)) || rows.getBoolean(5))
                        throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_UNSUPPORTED_OBJECT");
                    oid = rows.getLong(1);
                }
            }
            if (oid == 0) throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_LAYOUT_NOT_FOUND");
            return oid;
        }
    }

    @Override
    public boolean lockDatabase(Connection db, long key) throws SQLException {
        try (var query = db.prepareStatement("SELECT pg_catalog.pg_try_advisory_xact_lock(?)")) {
            query.setQueryTimeout(5);
            query.setLong(1, key);
            try (var rows = query.executeQuery()) {
                rows.next();
                return rows.getBoolean(1);
            }
        }
    }

    @Override
    public List<ObjectId> objects(Connection db, String schema, String prefix, String other, Set<String> suffixes)
            throws SQLException {
        var tables = new ArrayList<ObjectId>();
        try (var query = db.prepareStatement("""
                SELECT c.oid,c.relname,c.relkind,c.relpersistence,%s
                FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname=? ORDER BY c.oid
                """.formatted(rowSecurity))) {
            query.setString(1, schema);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    String name = rows.getString(2);
                    if (name.startsWith(other) && suffixes.contains(name.substring(other.length())))
                        throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_NAME_COLLISION");
                    if (!name.startsWith(prefix) || !suffixes.contains(name.substring(prefix.length()))) continue;
                    if (!"r".equals(rows.getString(3)) || !"p".equals(rows.getString(4)) || rows.getBoolean(5))
                        throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_UNSUPPORTED_OBJECT");
                    tables.add(new ObjectId(rows.getLong(1), name));
                }
            }
        }
        if (!tables.stream().map(ObjectId::name).collect(Collectors.toSet())
                .containsAll(List.of(NAMES.job(schema, prefix).name(), prefix + "table")))
            throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_LAYOUT_NOT_FOUND");
        return tables;
    }

    @Override
    public Set<String> owners(Connection db, Collection<String> schemas, String legacy, String current) throws SQLException {
        var result = new TreeSet<String>();
        try (var query = db.prepareStatement("SELECT c.relkind,c.relpersistence," + rowSecurity + ",c.relname FROM pg_catalog.pg_class c"
                + " JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=? AND c.relname IN (?,?)")) {
            query.setString(2, legacy);
            query.setString(3, current);
            for (String schema : schemas) {
                query.setString(1, schema);
                try (var rows = query.executeQuery()) {
                    if (!rows.next()) continue;
                    if (!"r".equals(rows.getString(1)) || !"p".equals(rows.getString(2)) || rows.getBoolean(3))
                        throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_UNSUPPORTED_OBJECT");
                    result.add(qualified(schema, rows.getString(4)));
                    if (rows.next()) throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_NAME_COLLISION");
                }
            }
        }
        return result;
    }

    private static List<String> names(Connection db, long table, boolean constraints, String prefix) throws SQLException {
        String sql = constraints ? "SELECT conname FROM pg_catalog.pg_constraint WHERE conrelid=?::oid"
                : "SELECT c.relname FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class c ON c.oid=i.indexrelid WHERE i.indrelid=?::oid";
        var result = new ArrayList<String>();
        try (var query = db.prepareStatement(sql)) {
            query.setLong(1, table);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    String name = rows.getString(1);
                    if (name.startsWith(prefix)) result.add(name);
                }
            }
        }
        result.sort(null);
        return result;
    }


    @Override
    public void lock(Connection db, Collection<String> relations) throws SQLException {
        try (var ddl = db.createStatement()) {
            ddl.execute("LOCK TABLE " + String.join(", ", relations) + " IN ACCESS EXCLUSIVE MODE NOWAIT");
        }
    }

    @Override
    public void rename(Connection db, Relation table, long oid, String from, String to, String renamed,
                       String aliasToExclude) throws SQLException {
        if (!matchingNames(db, oid, true, to, aliasToExclude).isEmpty()
                || !matchingNames(db, oid, false, to, aliasToExclude).isEmpty())
            throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_NAME_COLLISION");
        String relation = qualified(table.schema(), table.name());
        try (var ddl = db.createStatement()) {
            for (String constraint : matchingNames(db, oid, true, from, aliasToExclude))
                ddl.execute("ALTER TABLE " + relation + " RENAME CONSTRAINT " + quote(constraint)
                        + " TO " + quote(rename(constraint, from, to)));
            for (String index : matchingNames(db, oid, false, from, aliasToExclude))
                ddl.execute("ALTER INDEX " + qualified(table.schema(), index) + " RENAME TO " + quote(rename(index, from, to)));
            ddl.execute("ALTER TABLE " + relation + " RENAME TO " + quote(renamed));
        }
    }

    private static List<String> matchingNames(Connection db, long oid, boolean constraints, String prefix,
                                              String aliasToExclude) throws SQLException {
        var names = names(db, oid, constraints, prefix);
        if (aliasToExclude == null || aliasToExclude.equals(prefix) || !aliasToExclude.startsWith(prefix)) return names;
        return names.stream().filter(name -> !name.startsWith(aliasToExclude)).toList();
    }

    @Override
    public String rowJson(String alias) {
        return (compatibleCatalog ? "pg_catalog.row_to_json(" : "to_jsonb(") + quote(alias) + ")::text";
    }

    @Override
    public void rows(Connection db, String relation, Consumer<String> consume) throws SQLException {
        try (var query = db.createStatement()) {
            query.setFetchSize(256);
            try (var rows = query.executeQuery("SELECT " + rowJson("r") + " COLLATE \"C\" FROM " + relation + " r ORDER BY 1")) {
                while (rows.next()) consume.accept(rows.getString(1));
            }
        }
    }

    private static String rename(String name, String from, String to) {
        return to + name.substring(from.length());
    }

    private static String quote(String name) {
        return PgIdentifier.quote(name);
    }

    private static String qualified(String schema, String name) {
        return quote(schema) + "." + quote(name);
    }
}
