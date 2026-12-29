package io.github.rivomesh.cdc;

import io.github.rivomesh.PgIdentifier;
import io.github.rivomesh.PostgresRelationCatalog;
import io.github.rivomesh.api.JdbcOwnershipLayout;
import io.github.rivomesh.api.JdbcTargetProvider.NativeReceiptProfile;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;

/** Receipt naming for the GAUSS compatibility alias on its qualified non-openGauss engines. */
public final class GaussLegacyTargetLayout implements NativeReceiptProfile, io.github.rivomesh.api.ReplicationProfile.RowChangeTarget {
    private static final String MIXED = "GAUSS_LEGACY_TARGET_LAYOUT_MIXED";
    private static final String INVALID = "GAUSS_LEGACY_TARGET_LAYOUT_OBJECT_INVALID";
    private static final String INCOMPLETE = "GAUSS_LEGACY_TARGET_LAYOUT_INCOMPLETE";
    private static final String CHANGED = "GAUSS_LEGACY_TARGET_LAYOUT_CHANGED";
    private static final String IDENTITY = "GAUSS_LEGACY_TARGET_IDENTITY_REQUIRED";
    private static final String UNSUPPORTED = "GAUSS_LEGACY_TARGET_ENGINE_UNSUPPORTED";
    private static final List<String> JOB_KEY = List.of("pipeline_id", "subscription_id");
    private static final List<String> TABLE_KEY = List.of("pipeline_id", "subscription_id", "table_id");
    private static final List<String> OWNER_KEY = List.of("table_name");

    enum Engine { POSTGRESQL, HUAWEI_DEVELOPER_B }

    enum Naming {
        CURRENT("rm_sink_", JdbcOwnershipLayout.CURRENT_TABLE), LEGACY("rm3_sink_", JdbcOwnershipLayout.LEGACY_TABLE);

        private final String prefix;
        private final String owner;

        Naming(String prefix, String owner) {
            this.prefix = prefix;
            this.owner = owner;
        }

        String receipt(String suffix) { return prefix + suffix; }
    }

    record Relation(String schema, String name) {
        String sql() { return PgIdentifier.quote(schema) + "." + PgIdentifier.quote(name); }
    }

    record Selection(Engine engine, Naming naming, String metadataSchema, Set<String> destinations,
                     Map<Relation, Long> relations) implements Layout {
        @Override public String receiptName(String suffix) { return naming.receipt(suffix); }
        @Override public String ownershipTable() { return naming.owner; }

        @Override public void requireEngine(Connection connection) throws SQLException {
            GaussLegacyTargetLayout.requireEngine(connection, this);
        }

        @Override public Layout requireCurrent(Connection connection, Scope scope) throws SQLException {
            return require(connection, settings(scope), this);
        }

        @Override public void requireOwnership(Connection connection, String namespace) throws SQLException {
            GaussLegacyTargetLayout.requireOwnership(connection, namespace, this);
        }
    }

    record Settings(String product, String metadataSchema, Set<String> destinations, String pipelineId,
                    String id, String fingerprint, String generation) {
        Settings { destinations = Set.copyOf(destinations); }
    }

    @Override public Set<String> products() { return Set.of("GAUSS", "GAUSSDB"); }

    @Override public void validateTask(io.github.rivomesh.api.TaskScope.Target task, boolean configuredDatabaseSource) {
        if ("GAUSSDB".equals(task.product()) && !configuredDatabaseSource
                && !Set.of("MYSQL", "GAUSSDB").contains(task.sourceProduct()))
            throw new IllegalArgumentException("GAUSSDB_SOURCE_TARGET_PROFILE_UNAVAILABLE");
    }

    @Override public void requireLegacyJournalEngine(Connection connection) throws SQLException { engine(connection); }

    @Override public Layout select(Connection connection, Scope scope) throws SQLException {
        return select(connection, settings(scope));
    }

    private static Settings settings(Scope scope) {
        return new Settings(scope.product(), scope.metadata(), scope.namespaces(), scope.pipeline(),
                scope.subscription(), scope.fingerprint(), scope.generation());
    }

    static void requireEngine(Connection db, Selection expected) throws SQLException {
        if (engine(db) != expected.engine()) throw failure(CHANGED);
    }

    private static Engine engine(Connection db) throws SQLException {
        String version = GaussServerIdentity.serverVersion(db);
        if (version.startsWith("PostgreSQL ")) {
            if (GaussTargetProfile.hasDistributedCatalog(db)) throw failure(UNSUPPORTED);
            return Engine.POSTGRESQL;
        }
        return developerEngine(db, version);
    }

    private static Engine developerEngine(Connection db, String version) throws SQLException {
        GaussTargetProfile.requireDeveloperEngine(db, version);
        return Engine.HUAWEI_DEVELOPER_B;
    }

    static Selection select(Connection db, Settings settings) throws SQLException {
        Engine engine = "GAUSSDB".equals(settings.product)
                ? developerEngine(db, GaussServerIdentity.serverVersion(db)) : engine(db);
        Set<String> destinations = settings.destinations;
        var relations = new LinkedHashMap<>(inventory(db, settings.metadataSchema, engine, false));
        for (String destination : destinations) relations.putAll(inventory(db, destination, engine, true));
        boolean legacy = relations.keySet().stream().anyMatch(relation -> layout(relation.name()) == Naming.LEGACY);
        if (legacy && relations.keySet().stream().anyMatch(relation -> layout(relation.name()) == Naming.CURRENT))
            throw failure(MIXED);
        if (legacy && "GAUSSDB".equals(settings.product)) throw failure(INVALID);
        var naming = legacy ? Naming.LEGACY : Naming.CURRENT;
        var job = new Relation(settings.metadataSchema, naming.receipt("job"));
        var table = new Relation(settings.metadataSchema, naming.receipt("table"));
        var owners = destinations.stream().map(schema -> new Relation(schema, naming.owner)).filter(relations::containsKey).toList();
        for (var owner : owners) requirePrimaryKey(db, owner, OWNER_KEY);
        if (relations.containsKey(job)) requirePrimaryKey(db, job, JOB_KEY);
        if (relations.containsKey(table)) requirePrimaryKey(db, table, TABLE_KEY);
        if (legacy) {
            if (!relations.containsKey(job) || !relations.containsKey(table)) throw failure(INCOMPLETE);
            requireLegacyIdentity(db, settings, job, table, owners);
        } else {
            requireCurrentIdentity(db, settings, job, table, owners, relations);
        }
        return new Selection(engine, naming, settings.metadataSchema, destinations, Map.copyOf(relations));
    }

    static Selection require(Connection db, Settings settings, Selection expected) throws SQLException {
        var actual = select(db, settings);
        if (actual.engine() != expected.engine() || actual.naming() != expected.naming()
                || !actual.metadataSchema().equals(expected.metadataSchema())
                || !actual.destinations().equals(expected.destinations())
                || !actual.relations().entrySet().containsAll(expected.relations().entrySet())) throw failure(CHANGED);
        return actual;
    }

    static void requireOwnership(Connection db, String schema, Selection expected) throws SQLException {
        if (!expected.destinations().contains(schema)) throw failure(CHANGED);
        var relations = inventory(db, schema, expected.engine(), true);
        var owner = new Relation(schema, expected.ownershipTable());
        if (!relations.isEmpty() && !relations.containsKey(owner)) throw failure(MIXED);
        if (relations.size() > 1) throw failure(MIXED);
        Long prior = expected.relations().get(owner);
        if (prior != null && !prior.equals(relations.get(owner))) throw failure(CHANGED);
        if (relations.containsKey(owner)) requirePrimaryKey(db, owner, OWNER_KEY);
    }

    private static Naming layout(String name) {
        return name.startsWith(Naming.LEGACY.prefix) || JdbcOwnershipLayout.LEGACY_TABLE.equals(name) ? Naming.LEGACY : Naming.CURRENT;
    }

    private static Map<Relation, Long> inventory(Connection db, String schema, Engine engine, boolean ownership) throws SQLException {
        String scope = ownership ? "c.relname IN ('_rivomesh_owner','_rivomesh_owner_v3')" : """
                (c.relname IN ('rm_sink_job','rm_sink_table','rm3_sink_job','rm3_sink_table')
                OR (c.relkind NOT IN ('i','I') AND (left(c.relname, 8)='rm_sink_' OR left(c.relname, 9)='rm3_sink_')))
                """;
        String storage = engine == Engine.HUAWEI_DEVELOPER_B
                ? "c.parttype='n' AND NOT COALESCE('orientation=column'=ANY(c.reloptions),false)" : "true";
        String sql = """
                SELECT c.oid, c.relname, c.relkind='r' AND c.relpersistence='p' AND %s,
                       %s OR EXISTS (SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhrelid=c.oid OR i.inhparent=c.oid)
                 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname=? AND %s
                """.formatted(storage, PostgresRelationCatalog.rowSecurity(engine == Engine.HUAWEI_DEVELOPER_B), scope);
        var result = new LinkedHashMap<Relation, Long>();
        try (var query = db.prepareStatement(sql)) {
            query.setQueryTimeout(5);
            query.setString(1, schema);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    String name = rows.getString(2);
                    if ((!ownership && !allowedReceipt(name)) || !rows.getBoolean(3) || rows.getBoolean(4)
                            || result.putIfAbsent(new Relation(schema, name), rows.getLong(1)) != null) throw failure(INVALID);
                }
            }
        }
        return result;
    }

    private static boolean allowedReceipt(String name) {
        Naming naming = layout(name);
        return name.equals(naming.receipt("job")) || name.equals(naming.receipt("table"));
    }

    private static void requirePrimaryKey(Connection db, Relation relation, List<String> expected) throws SQLException {
        var columns = new TreeMap<Short, String>();
        try (var rows = db.getMetaData().getPrimaryKeys(db.getCatalog(), relation.schema(), relation.name())) {
            while (rows.next()) {
                if (!relation.schema().equals(rows.getString("TABLE_SCHEM")) || !relation.name().equals(rows.getString("TABLE_NAME"))) continue;
                if (columns.putIfAbsent(rows.getShort("KEY_SEQ"), rows.getString("COLUMN_NAME")) != null) throw failure(INVALID);
            }
        }
        if (!List.copyOf(columns.values()).equals(expected)) throw failure(INVALID);
    }

    private static boolean hasRows(Connection db, Relation relation) throws SQLException {
        try (var query = db.createStatement()) {
            query.setQueryTimeout(5);
            try (var rows = query.executeQuery("SELECT 1 FROM " + relation.sql() + " LIMIT 1")) { return rows.next(); }
        }
    }

    private static void requireCurrentIdentity(Connection db, Settings settings, Relation job, Relation table,
                                               List<Relation> owners, Map<Relation, Long> relations) throws SQLException {
        boolean hasJob = relations.containsKey(job);
        boolean hasTable = relations.containsKey(table);
        if (hasJob && hasTable) {
            if (hasScopedRow(db, job, settings, null)) return;
            if (hasScopedRow(db, table, settings, null)) throw failure(INCOMPLETE);
        } else if (hasJob && hasRows(db, job) || hasTable && hasRows(db, table)) {
            throw failure(INCOMPLETE);
        }
        for (var owner : owners) if (hasScopedRow(db, owner, settings, null)) throw failure(INCOMPLETE);
    }

    private static void requireLegacyIdentity(Connection db, Settings settings, Relation job, Relation table,
                                              List<Relation> owners) throws SQLException {
        String generation;
        boolean hasProgress;
        try (var query = db.prepareStatement("SELECT fingerprint,generation,stream_seq FROM " + job.sql()
                + " WHERE pipeline_id=? AND subscription_id=?")) {
            query.setQueryTimeout(5);
            query.setString(1, settings.pipelineId);
            query.setString(2, settings.id);
            try (var rows = query.executeQuery()) {
                if (!rows.next() || !Objects.equals(settings.fingerprint, rows.getString(1))) throw failure(IDENTITY);
                generation = rows.getString(2);
                if (generation == null || generation.isBlank() || settings.generation != null && !generation.equals(settings.generation))
                    throw failure(IDENTITY);
                hasProgress = rows.getLong(3) > 0;
            }
        }
        if (!hasProgress && !hasScopedRow(db, table, settings, null)) return;
        for (var owner : owners) if (hasScopedRow(db, owner, settings, generation)) return;
        throw failure(INCOMPLETE);
    }

    private static boolean hasScopedRow(Connection db, Relation relation, Settings settings, String generation) throws SQLException {
        String sql = "SELECT 1 FROM " + relation.sql() + " WHERE pipeline_id=? AND subscription_id=?"
                + (generation == null ? "" : " AND generation=?") + " LIMIT 1";
        try (var query = db.prepareStatement(sql)) {
            query.setQueryTimeout(5);
            query.setString(1, settings.pipelineId);
            query.setString(2, settings.id);
            if (generation != null) query.setString(3, generation);
            try (var rows = query.executeQuery()) { return rows.next(); }
        }
    }

    private static IllegalStateException failure(String code) { return new IllegalStateException(code); }
}
