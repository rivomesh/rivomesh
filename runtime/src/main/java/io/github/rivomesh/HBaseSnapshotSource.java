package io.github.rivomesh;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.HBaseRest;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.cdc.TargetProduct;

import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Copies the latest visible cells of selected HBase tables while source writes are quiesced. */
final class HBaseSnapshotSource implements SourceAdapter {
    static final String TYPE = "HBASE";
    private static final int CHUNK_LIMIT = 1024 * 1024;
    private static final int ROW_LIMIT = CHUNK_LIMIT / 2;
    private static final int KEY_LIMIT = 2048;
    private final PipelineConfig config;
    private final HBaseRest rest;
    private final SourcePosition baseline;

    static void validate(PipelineConfig config) {
        var source = config.source;
        if (source.jdbc == null || source.jdbc.url == null || source.clusterId == null
                || !source.clusterId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                || source.nodes == null || !source.nodes.isEmpty() || !Set.of("AUTO", "SINGLE").contains(source.topology))
            throw new IllegalArgumentException("HBASE_SOURCE_CONFIGURATION_INVALID");
        HBaseRest.endpoint(source.jdbc.url);
        if (config.sourceTables.isEmpty() || config.databases.stream().anyMatch(name -> !HBaseRest.namespace(name) || name.equals("hbase"))
                || config.sourceTables.values().stream().flatMap(List::stream).anyMatch(name -> !HBaseRest.table(name)))
            throw new IllegalArgumentException("HBASE_SOURCE_SELECTION_REQUIRED");
        if (config.targets.stream().anyMatch(target -> target == null || target.product != TargetProduct.POSTGRESQL
                || target.effectiveSyncMode() != PipelineConfig.SyncMode.SNAPSHOT_ONLY || target.reuseBusinessStructure()))
            throw new IllegalArgumentException("HBASE_SOURCE_POSTGRESQL_SNAPSHOT_REQUIRED");
    }

    HBaseSnapshotSource(PipelineConfig config) throws Exception {
        this.config = config;
        var source = config.source;
        rest = new HBaseRest(source.jdbc.url, source.username, source.password);
        checkProfile();
        baseline = new SourcePosition(ConnectorProtocol.SOURCE_POSITION.version(), TYPE, source.clusterId,
                Map.of("mode", "latest-cells-v1", "endpoint", Codec.sha256(HBaseRest.endpoint(source.jdbc.url).toString())));
    }

    private void checkProfile() throws Exception {
        String version = call(() -> rest.get("/version/cluster", 262_144)).path("Version").asText();
        if (!version.matches("2\\.6\\.[0-9]+")
                || config.source.expectedVersion != null && !version.equals(config.source.expectedVersion))
            throw failure("HBASE_SOURCE_26_REQUIRED", false, null);
    }

    @Override public String type() { return TYPE; }

    @Override public List<TableSchema> discover() throws Exception {
        var tables = new ArrayList<TableSchema>();
        for (String namespace : config.databases) {
            for (String name : config.sourceTables.get(namespace)) {
                String tableName = HBaseRest.tablePath(namespace, name);
                call(() -> rest.get("/" + tableName + "/schema", 262_144));
                var table = new TableSchema();
                table.database = namespace;
                table.name = name;
                table.sourceEngine = TYPE;
                table.id = TableSchema.identity(config.source.clusterId, namespace, name);
                table.columns.add(column("row_key", TableSchema.Type.BYTES));
                table.columns.add(column("cells", TableSchema.Type.JSON));
                table.primaryKey.add("row_key");
                table.validate();
                tables.add(table);
            }
        }
        return List.copyOf(tables);
    }

    private static TableSchema.Column column(String name, TableSchema.Type type) {
        var column = new TableSchema.Column();
        column.name = name;
        column.type = type;
        column.nullable = false;
        return column;
    }

    @Override public Snapshot snapshot(TableSchema table) throws Exception {
        if (!config.sourceTables.getOrDefault(table.database, List.of()).contains(table.name))
            throw failure("HBASE_SOURCE_SELECTION_REQUIRED", false, null);
        return new Scan(call(() -> rest.scanner(HBaseRest.tablePath(table.database, table.name))));
    }

    void checkRead(List<TableSchema> tables) throws Exception {
        for (var table : tables) {
            try (var cursor = snapshot(table)) { cursor.next(1); }
        }
    }

    private final class Scan implements Snapshot {
        private final String cursor;
        private JsonNode page;
        private int offset;
        private boolean ended;
        private String key;
        private int size;
        private final List<JsonNode> cells = new ArrayList<>();
        private List<Cell> pending;

        Scan(String cursor) { this.cursor = cursor; }
        @Override public SourcePosition baseline() { return baseline; }

        @Override public List<List<Cell>> next(int maximumRows) throws Exception {
            var result = new ArrayList<List<Cell>>();
            int bytes = 0;
            while (result.size() < maximumRows) {
                if (pending == null) pending = readRow();
                if (pending == null) break;
                int rowBytes = pending.get(0).value.length() + pending.get(1).value.length();
                if (!result.isEmpty() && bytes + rowBytes > CHUNK_LIMIT) break;
                result.add(pending);
                pending = null;
                bytes += rowBytes;
            }
            return result;
        }

        private List<Cell> readRow() throws Exception {
            // Stargate limits batches by cells. The same row key can span multiple pages.
            while (!ended || page != null && offset < page.size()) {
                if (page == null || offset == page.size()) {
                    JsonNode response = call(() -> rest.next(cursor, 4 * CHUNK_LIMIT));
                    if (response == null) { ended = true; break; }
                    page = response.path("Row");
                    offset = 0;
                    if (!page.isArray() || page.isEmpty()) throw invalidResponse();
                }
                var fragment = page.get(offset);
                String incoming = base64(fragment.get("key"), false);
                if (Base64.getDecoder().decode(incoming).length > KEY_LIMIT)
                    throw failure("HBASE_SOURCE_ROW_LIMIT", false, null);
                if (key != null && !key.equals(incoming)) {
                    if (java.util.Arrays.compareUnsigned(Base64.getDecoder().decode(key), Base64.getDecoder().decode(incoming)) >= 0)
                        throw invalidResponse();
                    return finishRow();
                }
                ++offset;
                key = incoming;
                var values = fragment.path("Cell");
                if (!values.isArray() || values.isEmpty()) throw invalidResponse();
                for (var value : values) {
                    String column = base64(value.get("column"), false);
                    String data = base64(value.get("$"), true);
                    var timestamp = value.path("timestamp");
                    if (!timestamp.isIntegralNumber() || !timestamp.canConvertToLong() || timestamp.longValue() < 0)
                        throw invalidResponse();
                    size += column.length() + data.length() + 80;
                    if (size + key.length() > ROW_LIMIT) throw failure("HBASE_SOURCE_ROW_LIMIT", false, null);
                    cells.add(Codec.JSON.createObjectNode().put("column_base64", column)
                            .put("value_base64", data).put("timestamp", timestamp.longValue()));
                }
            }
            return key == null ? null : finishRow();
        }

        private List<Cell> finishRow() {
            var row = List.of(Cell.value(key), Cell.value(Codec.encode(cells)));
            key = null;
            size = 0;
            cells.clear();
            return row;
        }

        @Override public void close() {
            try { rest.closeScanner(cursor); }
            catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
            catch (Exception ignored) { /* The server expires abandoned cursors. */ }
        }
    }

    private static String base64(JsonNode field, boolean empty) throws SyncFailure {
        if (field == null || !field.isTextual() || !empty && field.textValue().isEmpty()) throw invalidResponse();
        try { return Base64.getEncoder().encodeToString(Base64.getDecoder().decode(field.textValue())); }
        catch (IllegalArgumentException invalid) { throw invalidResponse(); }
    }

    @FunctionalInterface private interface RestCall<T> { T run() throws Exception; }

    private static <T> T call(RestCall<T> request) throws Exception {
        try { return request.run(); }
        catch (InterruptedException interruption) { throw interruption; }
        catch (Exception error) {
            for (Throwable cause = error; cause != null; cause = cause.getCause()) {
                if (cause instanceof HBaseRest.ResponseError response)
                    throw switch (response.status) {
                        case 401, 403 -> failure("HBASE_SOURCE_PERMISSION_DENIED", false, error);
                        case 404 -> failure("HBASE_SOURCE_OBJECT_OR_CURSOR_UNAVAILABLE", true, error);
                        case 413 -> failure("HBASE_SOURCE_RESPONSE_LIMIT", false, error);
                        default -> failure("HBASE_SOURCE_REST_REJECTED", response.status >= 500, error);
                    };
            }
            if (error instanceof com.fasterxml.jackson.core.JsonProcessingException) throw invalidResponse();
            throw failure("HBASE_SOURCE_CONNECTION_RETRY", true, error);
        }
    }

    private static SyncFailure invalidResponse() { return failure("HBASE_SOURCE_RESPONSE_INVALID", false, null); }
    private static SyncFailure failure(String code, boolean retryable, Exception error) {
        return new SyncFailure(code, "HBASE_SOURCE", retryable, code, error, null, 0, null);
    }

    @Override public SourcePosition position() { return baseline; }
    @Override public boolean includes(SourcePosition position, String transactionId) { return false; }
    @Override public boolean covers(SourcePosition captured, SourcePosition required) {
        return baseline.equals(captured) && baseline.equals(required);
    }
    @Override public void requireSeparateDatabase(String driver, String url, String username, String password) { }
    @Override public void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        checkProfile();
        if (captured != null && !baseline.equals(captured) || dependencies.stream().anyMatch(value -> !baseline.equals(value)))
            throw failure("HBASE_SOURCE_POSITION_CHANGED", false, null);
    }
    @Override public void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        validateFailover(captured, dependencies);
    }
    @Override public Stream stream(SourcePosition captured, Receiver receiver) {
        throw new UnsupportedOperationException("HBASE_SOURCE_POSTGRESQL_SNAPSHOT_REQUIRED");
    }
    @Override public void close() { }
}
