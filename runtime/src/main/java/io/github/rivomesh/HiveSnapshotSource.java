package io.github.rivomesh;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.HiveRows;
import io.github.rivomesh.cdc.HiveSqlClient;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/** One HiveServer2 query snapshot per transactional table. */
final class HiveSnapshotSource implements SourceAdapter {
    private final PipelineConfig config;
    private final SourcePosition baseline;

    static void validate(PipelineConfig config) {
        var source = config.source;
        if (source.jdbc == null || source.username == null || source.username.isBlank() || source.clusterId == null
                || !source.clusterId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}") || source.nodes == null
                || !source.nodes.isEmpty() || !Set.of("AUTO", "SINGLE").contains(source.topology))
            throw new IllegalArgumentException("HIVE_SOURCE_CONFIGURATION_INVALID");
        if (!config.onlySnapshots()) throw new IllegalArgumentException("HIVE_SOURCE_SNAPSHOT_ONLY");
        if (config.targets.stream().anyMatch(target -> target.product.materialized() || target.product.messaging()))
            throw new IllegalArgumentException("CATALOG_ANALYTICAL_SOURCE_TARGET_UNSUPPORTED");
        config.databases.forEach(HiveRows::q);
        try (var ignored = client(config)) { /* Validate the bounded HiveServer2 URL without connecting. */ }
    }

    HiveSnapshotSource(PipelineConfig config) throws Exception {
        this.config = config;
        try (var client = client(config)) {
            baseline = position(client);
        }
    }

    private static HiveSqlClient client(PipelineConfig config) {
        var source = config.source;
        return new HiveSqlClient(source.jdbc.url, source.username, source.password, 120, 64 * 1024, 4 * 1024 * 1024);
    }

    private SourcePosition position(HiveSqlClient client) throws Exception {
        String version = client.runStatement("SELECT version()", (rows, count) ->
                rows != null && rows.next() ? rows.getString(1) : null);
        if (version == null || !version.startsWith("4.0.1"))
            throw new IllegalStateException("HIVE_SOURCE_VERSION_UNSUPPORTED");
        return new SourcePosition(ConnectorProtocol.SOURCE_POSITION.version(), type(), config.source.clusterId,
                Map.of("mode", "snapshot", "identity", Codec.sha256(config.source.jdbc.url + "/" + version)));
    }

    @Override public String type() { return "HIVE"; }

    @Override public List<TableSchema> discover() throws Exception {
        var tables = new ArrayList<TableSchema>();
        try (var client = client(config)) {
            for (String database : config.databases) {
                String namespace = HiveRows.q(database);
                var names = new TreeSet<>(names(client, "SHOW TABLES IN " + namespace));
                names.removeAll(names(client, "SHOW VIEWS IN " + namespace));
                List<String> selected = config.sourceTables.getOrDefault(database, List.of());
                if (!selected.isEmpty() && !names.containsAll(selected))
                    throw new IllegalStateException("HIVE_SOURCE_TABLE_SCOPE_UNAVAILABLE");
                if (!selected.isEmpty()) names.retainAll(selected);
                if (names.isEmpty()) throw new IllegalStateException("HIVE_SOURCE_TABLE_SCOPE_UNAVAILABLE");
                for (String table : names) tables.add(describe(client, database, table));
            }
        }
        return List.copyOf(tables);
    }

    private static List<String> names(HiveSqlClient client, String sql) throws Exception {
        return client.query(sql).stream().map(row -> row.get("tab_name")).filter(java.util.Objects::nonNull).toList();
    }

    private TableSchema describe(HiveSqlClient client, String database, String name) throws Exception {
        var table = new TableSchema();
        table.sourceEngine = type();
        table.database = database;
        table.name = name;
        table.id = Codec.sha256(baseline.getPayload().get("identity") + "/" + database + "/" + name);
        String qualified = qualified(table);
        if (client.query("SHOW TBLPROPERTIES " + qualified + " ('transactional')").stream()
                .flatMap(row -> row.values().stream()).noneMatch("true"::equalsIgnoreCase))
            throw new IllegalStateException("HIVE_SOURCE_TRANSACTIONAL_TABLE_REQUIRED");
        client.runStatement("SELECT * FROM " + qualified + " LIMIT 0", (rows, count) -> {
            var metadata = rows.getMetaData();
            for (int index = 1; index <= metadata.getColumnCount(); index++) {
                var column = JdbcSnapshotRows.column(metadata, index, type());
                column.name = column.name.substring(column.name.lastIndexOf('.') + 1);
                table.columns.add(column);
            }
            return null;
        });
        table.validate();
        return table;
    }

    private static String qualified(TableSchema table) {
        return HiveRows.q(table.database) + "." + HiveRows.q(table.name);
    }

    @Override public Snapshot snapshot(TableSchema table) throws Exception {
        var client = client(config);
        try {
            if (!baseline.equals(position(client))) throw new IllegalStateException("HIVE_SOURCE_IDENTITY_CHANGED");
            client.execute("SET hive.query.results.cache.enabled=false");
            if (!Codec.encode(describe(client, table.database, table.name)).equals(Codec.encode(table)))
                throw new IllegalStateException("SOURCE_SCHEMA_CHANGED_REQUIRES_PLAN");
            String select = String.join(",", table.columns.stream().map(column -> HiveRows.q(column.name)).toList());
            var cursor = client.openRows("SELECT " + select + " FROM " + qualified(table));
            return new Snapshot() {
                @Override public SourcePosition baseline() { return baseline; }
                @Override public List<List<Cell>> next(int maximumRows) throws Exception {
                    return cursor.read((rows, count) -> {
                        var batch = new ArrayList<List<Cell>>();
                        while (batch.size() < maximumRows && rows.next()) {
                            var row = new ArrayList<Cell>(table.columns.size());
                            for (int i = 0; i < table.columns.size(); i++)
                                row.add(JdbcSnapshotRows.cell(rows, i + 1, table.columns.get(i), type()));
                            batch.add(row);
                        }
                        return batch;
                    });
                }
                @Override public void close() throws Exception {
                    try (client; cursor) { /* Close the cursor before its session. */ }
                }
            };
        } catch (Exception failure) {
            client.close();
            throw failure;
        }
    }

    @Override public SourcePosition position() throws Exception {
        try (var client = client(config)) { return position(client); }
    }

    @Override public boolean covers(SourcePosition captured, SourcePosition required) {
        return baseline.equals(captured) && baseline.equals(required);
    }

    @Override public void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        var observed = position();
        if (!baseline.equals(observed) || captured != null && !baseline.equals(captured)
                || dependencies.stream().anyMatch(dependency -> !baseline.equals(dependency)))
            throw new IllegalStateException("HIVE_SOURCE_IDENTITY_CHANGED");
    }

    @Override public void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        validateFailover(captured, dependencies);
    }

    @Override public Stream stream(SourcePosition captured, Receiver receiver) {
        throw new UnsupportedOperationException("HIVE_SOURCE_SNAPSHOT_ONLY");
    }

    @Override public void requireSeparateDatabase(String driver, String url, String user, String password) {
        // HiveServer2 is not a transactional journal backend.
    }

    @Override public boolean includes(SourcePosition position, String transactionId) { return false; }
    @Override public void close() {}
}
