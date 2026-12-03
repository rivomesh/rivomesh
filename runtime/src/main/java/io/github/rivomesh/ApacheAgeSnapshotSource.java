package io.github.rivomesh;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.ApacheAgeJdbc;
import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.cdc.TargetProduct;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

final class ApacheAgeSnapshotSource implements SourceAdapter {
    static final String TYPE = "APACHE_AGE";
    static final String TABLE = "graph_entities";
    private final PipelineConfig config;
    private final SourcePosition baseline;

    static void validate(PipelineConfig config) {
        if (config.source.jdbc == null || config.source.username == null || config.source.username.isBlank()
                || config.source.clusterId == null || !config.source.clusterId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                || config.source.nodes == null || !config.source.nodes.isEmpty() || !Set.of("AUTO", "SINGLE").contains(config.source.topology))
            throw new IllegalArgumentException("AGE_SOURCE_CONFIGURATION_INVALID");
        PipelineConfig.url(TargetProduct.APACHE_AGE, config.source.jdbc.url);
        if (config.databases.stream().anyMatch(name -> !ApacheAgeJdbc.graphName(name))
                || config.sourceTables.values().stream().anyMatch(tables -> !List.of(TABLE).equals(tables)))
            throw new IllegalArgumentException("AGE_SOURCE_GRAPH_REQUIRED");
        if (!config.onlySnapshots() || config.targets.stream().anyMatch(target -> target.product != TargetProduct.POSTGRESQL
                || target.reuseBusinessStructure()))
            throw new IllegalArgumentException("AGE_SOURCE_POSTGRESQL_FULL_REQUIRED");
    }

    ApacheAgeSnapshotSource(PipelineConfig config) throws Exception {
        this.config = config;
        try (var db = open()) { baseline = position(db); }
    }

    private Connection open() throws Exception {
        return ApacheAgeJdbc.open(config.source.jdbc.url, config.source.username, config.source.password);
    }

    private SourcePosition position(Connection db) throws Exception {
        var graphs = new java.util.TreeMap<String, String>();
        for (String graph : config.databases) {
            String oid = ApacheAgeJdbc.graphId(db, graph);
            if (oid == null) throw new IllegalStateException("AGE_SOURCE_GRAPH_NOT_FOUND");
            graphs.put(graph, oid);
        }
        return new SourcePosition(ConnectorProtocol.SOURCE_POSITION.version(), TYPE, config.source.clusterId,
                Map.of("database", ApacheAgeJdbc.databaseIdentity(db), "graphs", Codec.sha256(Codec.encode(graphs))));
    }

    @Override public List<TableSchema> discover() {
        var schemas = new ArrayList<TableSchema>();
        for (String graph : config.databases) {
            var table = new TableSchema();
            table.id = TableSchema.identity(config.source.clusterId, graph, TABLE);
            table.database = graph;
            table.name = TABLE;
            table.sourceEngine = TYPE;
            table.columns = List.of(column("entity_id", TableSchema.Type.STRING, false), column("kind", TableSchema.Type.STRING, false),
                    column("label", TableSchema.Type.STRING, false), column("start_id", TableSchema.Type.STRING, true),
                    column("end_id", TableSchema.Type.STRING, true), column("properties", TableSchema.Type.JSON, false));
            table.primaryKey.add("entity_id");
            table.validate();
            schemas.add(table);
        }
        return List.copyOf(schemas);
    }

    private static TableSchema.Column column(String name, TableSchema.Type type, boolean nullable) {
        var column = new TableSchema.Column();
        column.name = name;
        column.type = type;
        column.nullable = nullable;
        return column;
    }

    void checkRead() throws Exception {
        for (var table : discover()) try (var scan = snapshot(table)) { scan.next(1); }
    }

    @Override public Snapshot snapshot(TableSchema table) throws Exception {
        var db = open();
        try {
            db.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            db.setReadOnly(true);
            db.setAutoCommit(false);
            if (!baseline.equals(position(db))) throw new IllegalStateException("AGE_SOURCE_IDENTITY_CHANGED");
            return new Scan(db, table.database, ApacheAgeJdbc.labels(db, table.database));
        } catch (Exception failure) {
            try { db.close(); } catch (Exception close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    private final class Scan implements Snapshot {
        private final Connection db;
        private final String graph;
        private final List<ApacheAgeJdbc.Label> labels;
        private int label;
        private Statement query;
        private ResultSet rows;

        Scan(Connection db, String graph, List<ApacheAgeJdbc.Label> labels) {
            this.db = db;
            this.graph = graph;
            this.labels = labels;
        }

        @Override public SourcePosition baseline() { return baseline; }

        @Override public List<List<Cell>> next(int maximumRows) throws Exception {
            var output = new ArrayList<List<Cell>>();
            while (output.size() < maximumRows) {
                if (rows == null) {
                    if (label == labels.size()) break;
                    var selected = labels.get(label);
                    boolean edge = selected.kind().equals("e");
                    if (!edge && !selected.kind().equals("v")) throw new IllegalStateException("AGE_SOURCE_LABEL_INVALID");
                    query = db.createStatement();
                    query.setFetchSize(128);
                    query.setQueryTimeout(45);
                    rows = query.executeQuery("SELECT id::text,"
                            + (edge ? "start_id::text,end_id::text," : "NULL::text,NULL::text,")
                            + "properties::text FROM ONLY " + ApacheAgeJdbc.qualified(graph, selected.name()));
                }
                if (!rows.next()) {
                    closeLabel();
                    ++label;
                    continue;
                }
                var selected = labels.get(label);
                String name = selected.name().startsWith("_ag_label_") ? "" : selected.name();
                String properties = rows.getString(4);
                if (properties == null || properties.length() > 65536)
                    throw new IllegalStateException("AGE_PROPERTIES_LIMIT");
                try {
                    if (!Codec.JSON.readTree(properties).isObject()) throw new IllegalStateException("AGE_PROPERTIES_JSON_REQUIRED");
                } catch (com.fasterxml.jackson.core.JsonProcessingException invalid) {
                    throw new IllegalStateException("AGE_PROPERTIES_JSON_REQUIRED");
                }
                output.add(List.of(Cell.value(rows.getString(1)), Cell.value(selected.kind()), Cell.value(name),
                        Cell.value(rows.getString(2)), Cell.value(rows.getString(3)), Cell.value(properties)));
            }
            return output;
        }

        private void closeLabel() throws Exception {
            var active = rows;
            var statement = query;
            rows = null;
            query = null;
            try (statement; active) { }
        }

        @Override public void close() throws Exception { try (db) { closeLabel(); } }
    }

    @Override public String type() { return TYPE; }
    @Override public SourcePosition position() throws Exception { try (var db = open()) { return position(db); } }
    @Override public boolean covers(SourcePosition captured, SourcePosition required) {
        return baseline.equals(captured) && baseline.equals(required);
    }
    @Override public boolean includes(SourcePosition position, String transactionId) { return false; }
    @Override public void requireSeparateDatabase(String driver, String url, String user, String password) throws Exception {
        if (!"org.postgresql.Driver".equals(driver)) return;
        try (var db = JdbcConnections.open(driver, url, user, password)) {
            if (baseline.getPayload().get("database").equals(ApacheAgeJdbc.databaseIdentity(db)))
                throw new IllegalStateException("SOURCE_JOURNAL_OR_TARGET_FEEDBACK_LOOP");
        }
    }
    @Override public void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        validateFailover(captured, dependencies);
    }
    @Override public void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        var now = position();
        if (!baseline.equals(now) || captured != null && !now.equals(captured) || dependencies.stream().anyMatch(p -> !now.equals(p)))
            throw new IllegalStateException("AGE_SOURCE_IDENTITY_CHANGED");
    }
    @Override public Stream stream(SourcePosition captured, Receiver receiver) {
        throw new UnsupportedOperationException("AGE_SOURCE_POSTGRESQL_FULL_REQUIRED");
    }
    @Override public void close() { }
}
