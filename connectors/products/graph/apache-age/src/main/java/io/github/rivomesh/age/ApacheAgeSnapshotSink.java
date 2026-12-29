package io.github.rivomesh.age;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.NativeSnapshotProvider.SinkSettings;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.Journal;
import io.github.rivomesh.cdc.PublicationStore;
import io.github.rivomesh.cdc.SinkAdapter;
import io.github.rivomesh.cdc.SourceTransaction;
import io.github.rivomesh.cdc.TableSchema;
import org.postgresql.util.PGobject;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Stages graph entities before committing native vertices, edges and the publication receipt together. */
final class ApacheAgeSnapshotSink implements SinkAdapter {
    public static final String TABLE = "graph_entities";
    private static final int MAX_ENTITIES = 5000;
    private static final List<String> COLUMNS = List.of("entity_id", "kind", "label", "start_id", "end_id", "properties");
    private final SinkSettings settings;
    private final PublicationStore store;
    private final String graph;
    private final String control;
    private final String owner;
    private String identity;
    private record State(String instance, long epoch, String graphId, String seal) { }
    private record Vertex(String id, String label) { }

    ApacheAgeSnapshotSink(SinkSettings settings, PublicationStore store) throws Exception {
        this.settings = settings;
        this.store = store;
        graph = settings.mappings().values().iterator().next();
        control = "rivo_age_" + graph;
        owner = Codec.sha256(Codec.encode(List.of(store.pipelineId(), settings.subscriptionId(), store.generation(), settings.fingerprint())));
    }

    public static void validateTable(TableSchema table) {
        if (!TABLE.equals(table.name) || !List.of("entity_id").equals(table.primaryKey)
                || !table.columns.stream().map(column -> column.name).collect(java.util.stream.Collectors.toSet()).equals(java.util.Set.copyOf(COLUMNS))
                || table.columns.size() != COLUMNS.size())
            throw blocked("AGE_TARGET_ENTITY_TABLE_REQUIRED");
        for (var column : table.columns) {
            if (column.type != ("properties".equals(column.name) ? TableSchema.Type.JSON : TableSchema.Type.STRING))
                throw blocked("AGE_TARGET_ENTITY_TABLE_REQUIRED");
        }
    }

    private Connection transaction() throws Exception {
        var db = ApacheAgeJdbc.open(settings.login());
        try {
            db.setAutoCommit(false);
            return db;
        } catch (Exception failed) {
            try { db.close(); } catch (Exception close) { failed.addSuppressed(close); }
            throw failed;
        }
    }

    private String name(String table) { return ApacheAgeJdbc.qualified(control, table); }
    @Override public String id() { return settings.subscriptionId(); }
    @Override public boolean includes(TableSchema schema) { return settings.mappings().containsKey(schema.database); }
    @Override public Consistency consistency() { return Consistency.BATCH_PUBLICATION; }
    @Override public Checkpoint checkpoint() throws Exception { return store.checkpoint(); }

    @Override public Checkpoint activate(long epoch) throws Exception {
        var checkpoint = store.activate(epoch);
        if (!settings.incremental() && checkpoint.sequence != 0) throw blocked("AGE_SNAPSHOT_ONLY");
        String pinned = store.progress();
        try (var db = transaction()) {
            try (var lock = db.prepareStatement("SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended(?, 0))")) {
                lock.setString(1, control);
                lock.execute();
            }
            boolean namespace;
            try (var read = db.prepareStatement("SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname=?")) {
                read.setString(1, control);
                try (var rows = read.executeQuery()) { namespace = rows.next(); }
            }
            if (!namespace) {
                if (pinned != null || ApacheAgeJdbc.graphId(db, graph) != null)
                    throw blocked("AGE_TARGET_NAMESPACE_IN_USE");
                try (var sql = db.createStatement()) {
                    sql.execute("CREATE SCHEMA " + ApacheAgeJdbc.quote(control));
                    sql.execute("CREATE TABLE " + name("ownership") + " (owner text PRIMARY KEY, instance text NOT NULL,"
                            + " epoch bigint NOT NULL, graph_id text, seal text)");
                    sql.execute("CREATE TABLE " + name("parts") + " (id text PRIMARY KEY, digest text NOT NULL)");
                    sql.execute("CREATE TABLE " + name("entities") + " (entity_id text PRIMARY KEY, kind text NOT NULL,"
                            + " label text NOT NULL, start_id text, end_id text, properties jsonb NOT NULL)");
                }
                try (var insert = db.prepareStatement("INSERT INTO " + name("ownership") + " VALUES (?,?,?,NULL,NULL)")) {
                    insert.setString(1, owner);
                    insert.setString(2, UUID.randomUUID().toString());
                    insert.setLong(3, epoch);
                    insert.executeUpdate();
                }
            }
            var state = lock(db);
            if (state.epoch > epoch) throw store.fenced();
            if (!java.util.Objects.equals(state.graphId, ApacheAgeJdbc.graphId(db, graph)))
                throw blocked("AGE_TARGET_GRAPH_CHANGED");
            identity = "AGE_GRAPH_SNAPSHOT_V1:" + ApacheAgeJdbc.databaseIdentity(db) + ":" + state.instance;
            if (pinned != null && !pinned.equals(identity)) throw blocked("AGE_TARGET_IDENTITY_CHANGED");
            try (var update = db.prepareStatement("UPDATE " + name("ownership") + " SET epoch=? WHERE owner=?")) {
                update.setLong(1, epoch);
                update.setString(2, owner);
                update.executeUpdate();
            }
            db.commit();
        }
        store.identity(epoch, identity);
        if (pinned == null) store.progress(epoch, null, identity);
        return checkpoint;
    }

    private State lock(Connection db) throws Exception {
        try (var query = db.createStatement();
             var rows = query.executeQuery("SELECT owner,instance,epoch,graph_id,seal FROM " + name("ownership") + " FOR UPDATE")) {
            if (!rows.next() || !owner.equals(rows.getString(1))) throw blocked("AGE_TARGET_NAMESPACE_IN_USE");
            var state = new State(rows.getString(2), rows.getLong(3), rows.getString(4), rows.getString(5));
            if (rows.next()) throw blocked("AGE_TARGET_IDENTITY_CHANGED");
            return state;
        } catch (SQLException error) {
            if ("42P01".equals(error.getSQLState())) throw blocked("AGE_TARGET_NAMESPACE_IN_USE");
            throw error;
        }
    }

    private State fence(Connection db, long epoch) throws Exception {
        var state = lock(db);
        if (state.epoch != epoch) throw store.fenced();
        if (identity == null || !identity.endsWith(":" + state.instance)) throw blocked("AGE_TARGET_IDENTITY_CHANGED");
        return state;
    }

    @Override public void prepare(long epoch, TableSchema table) throws Exception {
        store.check(epoch);
        validateTable(table);
        store.schemaPrepared(epoch, table);
        publication.register(table);
    }

    @Override public SnapshotCheckpoint beginSnapshot(long epoch, TableSchema schema, Journal.SnapshotState snapshot) throws Exception {
        store.check(epoch);
        manifest(schema, snapshot);
        var cp = store.snapshot(schema.id);
        if (cp == null) {
            store.begin(epoch, schema, snapshot);
            cp = store.snapshot(schema.id);
        }
        if (!snapshot.snapshotId.equals(cp.snapshotId)) throw blocked("AGE_TARGET_MANIFEST_CHANGED");
        if (cp.nextPart > 0) {
            try (var db = transaction()) {
                fence(db, epoch);
                if (part(db, snapshot.snapshotId, cp.nextPart - 1) == null) throw blocked("AGE_TARGET_RECEIPT_MISSING");
                db.rollback();
            }
        }
        return cp;
    }

    private String part(Connection db, String snapshot, int sequence) throws SQLException {
        try (var query = db.prepareStatement("SELECT digest FROM " + name("parts") + " WHERE id=?")) {
            query.setString(1, snapshot + ":" + sequence);
            try (var result = query.executeQuery()) { return result.next() ? result.getString(1) : null; }
        }
    }

    @Override public void snapshotPart(long epoch, TableSchema schema, String snapshot, Journal.SnapshotPart part) throws Exception {
        store.check(epoch);
        var cp = store.snapshot(schema.id);
        if (cp == null || !snapshot.equals(cp.snapshotId) || !"BUILDING".equals(cp.state)
                || part == null || part.rows == null || part.rows.isEmpty() || part.part != cp.nextPart)
            throw blocked("AGE_TARGET_PART_INVALID");
        String expected = Codec.sha256(Codec.encode(part.rows));
        try (var db = transaction()) {
            if (fence(db, epoch).seal != null) throw blocked("AGE_TARGET_MANIFEST_CHANGED");
            String prior = part(db, snapshot, part.part);
            if (prior == null) {
                try (var insert = db.prepareStatement("INSERT INTO " + name("entities") + " VALUES (?,?,?,?,?,?::jsonb)")) {
                    var indices = COLUMNS.stream().mapToInt(schema::column).toArray();
                    for (var row : part.rows) {
                        for (int column = 0; column < indices.length; column++)
                            insert.setString(column + 1, row.get(indices[column]).value);
                        insert.addBatch();
                    }
                    insert.executeBatch();
                }
                try (var insert = db.prepareStatement("INSERT INTO " + name("parts") + " VALUES (?,?)")) {
                    insert.setString(1, snapshot + ":" + part.part);
                    insert.setString(2, expected);
                    insert.executeUpdate();
                }
            } else if (!prior.equals(expected)) {
                throw blocked("AGE_TARGET_RECEIPT_CHANGED");
            }
            db.commit();
        }
        store.part(epoch, schema, snapshot, part.part, part.rows.size(), expected);
    }

    @Override public void finishSnapshot(long epoch, TableSchema schema, Journal.SnapshotState snapshot) throws Exception {
        store.check(epoch);
        manifest(schema, snapshot);
        var cp = store.snapshot(schema.id);
        if (cp == null || !snapshot.snapshotId.equals(cp.snapshotId) || cp.nextPart != snapshot.nextPart || cp.rows != snapshot.rows)
            throw blocked("AGE_TARGET_MANIFEST_CHANGED");
        String seal = Codec.sha256(Codec.encode(List.of(snapshot.snapshotId, snapshot.rows, snapshot.nextPart)));
        try (var db = transaction()) {
            var state = fence(db, epoch);
            if (state.seal == null) {
                if ("COMPLETE".equals(cp.state) || ApacheAgeJdbc.graphId(db, graph) != null) throw blocked("AGE_TARGET_GRAPH_CHANGED");
                buildGraph(db, snapshot.rows);
                try (var update = db.prepareStatement("UPDATE " + name("ownership") + " SET graph_id=?,seal=? WHERE owner=?")) {
                    String graphId = ApacheAgeJdbc.graphId(db, graph);
                    if (graphId == null) throw blocked("AGE_TARGET_GRAPH_CHANGED");
                    update.setString(1, graphId);
                    update.setString(2, seal);
                    update.setString(3, owner);
                    update.executeUpdate();
                }
            } else if (!seal.equals(state.seal) || state.graphId == null || !state.graphId.equals(ApacheAgeJdbc.graphId(db, graph))) {
                throw blocked("AGE_TARGET_GRAPH_CHANGED");
            }
            db.commit();
        }
        if (!"COMPLETE".equals(cp.state)) store.finish(epoch, schema, snapshot);
    }

    private void buildGraph(Connection db, long expectedRows) throws Exception {
        try (var query = db.createStatement(); var rows = query.executeQuery("SELECT count(*) FROM " + name("entities"))) {
            if (!rows.next() || rows.getLong(1) != expectedRows) throw blocked("AGE_TARGET_MANIFEST_CHANGED");
        }
        try (var create = db.prepareStatement("SELECT ag_catalog.create_graph(?::name)")) {
            create.setString(1, graph);
            create.execute();
        }
        project(db);
    }

    private void project(Connection db) throws Exception {
        int count=0;
        var vertices = new HashMap<String, Vertex>();
        try (var query = db.createStatement()) {
            query.setFetchSize(32);
            try (var rows = query.executeQuery("SELECT entity_id,kind,label,start_id,end_id,properties::text FROM "
                    + name("entities") + " ORDER BY kind DESC,entity_id")) {
                while (rows.next()) {
                    if (++count>MAX_ENTITIES) throw blocked("AGE_TARGET_ENTITY_LIMIT");
                    String key = rows.getString(1), kind = rows.getString(2), label = label(rows.getString(3));
                    var properties = Codec.JSON.readTree(rows.getString(6));
                    if (!properties.isObject()) throw blocked("AGE_PROPERTIES_JSON_REQUIRED");
                    var bindings = Codec.JSON.createObjectNode();
                    String pattern = attributes(properties, bindings);
                    if (kind.equals("v")) {
                        if (rows.getString(4) != null || rows.getString(5) != null) throw blocked("AGE_VERTEX_INVALID");
                        String id = cypher(db, "CREATE (v" + label + pattern + ") RETURN id(v)", bindings);
                        vertices.put(key, new Vertex(id, label));
                    } else if (kind.equals("e") && !label.isEmpty()) {
                        var left = vertices.get(rows.getString(4));
                        var right = vertices.get(rows.getString(5));
                        if (left == null || right == null) throw blocked("AGE_EDGE_ENDPOINT_NOT_FOUND");
                        bindings.put("left", Long.parseLong(left.id));
                        bindings.put("right", Long.parseLong(right.id));
                        cypher(db, "MATCH (a" + left.label + "),(b" + right.label + ") WHERE id(a)=$left AND id(b)=$right "
                                + "CREATE (a)-[e" + label + pattern + "]->(b) RETURN id(e)", bindings);
                    } else throw blocked("AGE_ENTITY_KIND_INVALID");
                }
            }
        }
    }

    private String cypher(Connection db, String query, JsonNode bindings) throws Exception {
        String text = "SELECT result::text FROM ag_catalog.cypher('" + graph + "', $$ " + query
                + " $$, ?) AS (result ag_catalog.agtype)";
        try (PreparedStatement call = db.prepareStatement(text)) {
            var value = new PGobject();
            value.setType("agtype");
            value.setValue(Codec.encode(bindings));
            call.setObject(1, value);
            call.setQueryTimeout(15);
            try (var row = call.executeQuery()) {
                if (!row.next()) throw blocked("AGE_TARGET_PROJECTION_INCOMPLETE");
                String id = row.getString(1);
                if (id == null || !id.matches("-?[0-9]+") || row.next()) throw blocked("AGE_TARGET_PROJECTION_INCOMPLETE");
                return id;
            }
        }
    }

    private static String attributes(JsonNode values, com.fasterxml.jackson.databind.node.ObjectNode args) {
        var fields = new ArrayList<String>();
        values.fields().forEachRemaining(entry -> {
            if (fields.size() >= 64 || !entry.getKey().matches("[A-Za-z_][A-Za-z0-9_]{0,62}"))
                throw blocked("AGE_PROPERTY_KEY_INVALID");
            String parameter = "p" + fields.size();
            fields.add("`" + entry.getKey() + "`:$" + parameter);
            args.set(parameter, entry.getValue());
        });
        return fields.isEmpty() ? "" : " {" + String.join(",", fields) + "}";
    }

    private static String label(String name) {
        if (name == null) throw blocked("AGE_LABEL_INVALID");
        if (name.isEmpty()) return "";
        if (!name.matches("[A-Za-z_][A-Za-z0-9_]{0,62}") || name.startsWith("_ag_label_"))
            throw blocked("AGE_LABEL_INVALID");
        return ":`" + name + "`";
    }

    private static void manifest(TableSchema table, Journal.SnapshotState state) {
        if (state == null || !table.id.equals(state.tableId) || state.schemaVersion != table.version || state.snapshotId == null
                || !"COMPLETE".equals(state.state)) throw blocked("AGE_TARGET_MANIFEST_CHANGED");
        if (state.rows > MAX_ENTITIES) throw blocked("AGE_TARGET_ENTITY_LIMIT");
    }

    private static IllegalStateException blocked(String code) { return new IllegalStateException(code); }
    private final io.github.rivomesh.cdc.KeyedPublication publication = new io.github.rivomesh.cdc.KeyedPublication();

    @Override public void apply(long epoch, long sequence, SourceTransaction transaction) throws Exception {
        if (!settings.incremental()) throw new UnsupportedOperationException("AGE_SNAPSHOT_ONLY");
        publication.apply(store, epoch, sequence, transaction, (digest, rows) -> {
            try (var db=transaction()) {
                var state=fence(db,epoch);
                if (state.seal==null || state.graphId==null || !state.graphId.equals(ApacheAgeJdbc.graphId(db,graph)))
                    throw blocked("AGE_TARGET_GRAPH_CHANGED");
                String batch="delta-"+sequence;
                var previous=part(db,batch,0);
                if (previous!=null) {
                    if (!previous.equals(digest)) throw blocked("AGE_TARGET_RECEIPT_CHANGED");
                    db.rollback();
                    return;
                }
                try (var remove=db.prepareStatement("DELETE FROM "+name("entities")+" WHERE entity_id=?");
                     var insert=db.prepareStatement("INSERT INTO "+name("entities")+" VALUES (?,?,?,?,?,?::jsonb)")) {
                    for (var row:rows) {
                        remove.setString(1,row.key().getFirst().value);
                        remove.executeUpdate();
                        if (row.image()!=null) {
                            for (int i=0;i<COLUMNS.size();i++)
                                insert.setString(i+1,row.image().get(row.schema().column(COLUMNS.get(i))).value);
                            insert.executeUpdate();
                        }
                    }
                }
                // Dedicated bounded projection. Rebuild edges after all endpoint changes in this commit.
                try (var sql=db.createStatement()) {
                    sql.execute("SELECT * FROM ag_catalog.cypher('"+graph+"', $$ MATCH (v) DETACH DELETE v $$) AS (v ag_catalog.agtype)");
                }
                project(db);
                try (var insert=db.prepareStatement("INSERT INTO "+name("parts")+" VALUES (?,?)")) {
                    insert.setString(1,batch+":0");
                    insert.setString(2,digest);
                    insert.executeUpdate();
                }
                store.check(epoch);
                db.commit();
            }
        });
    }
    @Override public Map<String, Object> diagnostics() { return Map.of("id", id(), "consistency", consistency().name()); }
    @Override public void close() { }
}
