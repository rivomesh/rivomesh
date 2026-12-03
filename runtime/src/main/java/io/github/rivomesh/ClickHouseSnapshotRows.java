package io.github.rivomesh;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.ClickHouseHttpClient;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;

/** Single-query MergeTree snapshots with a bounded streaming JSON decoder. */
final class ClickHouseSnapshotRows implements AutoCloseable {
    private static final int TABLE_LIMIT = 1000;
    private static final int COLUMN_LIMIT = 512;
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Set<String> ENGINES = Set.of("MergeTree", "ReplicatedMergeTree", "ReplacingMergeTree",
            "ReplicatedReplacingMergeTree", "AggregatingMergeTree", "ReplicatedAggregatingMergeTree",
            "SummingMergeTree", "ReplicatedSummingMergeTree", "CollapsingMergeTree", "ReplicatedCollapsingMergeTree",
            "VersionedCollapsingMergeTree", "ReplicatedVersionedCollapsingMergeTree");

    private final ClickHouseHttpClient client;
    private final String clusterId;
    private final String endpoint;

    ClickHouseSnapshotRows(ClickHouseHttpClient.Settings settings, String clusterId) throws Exception {
        client = new ClickHouseHttpClient(settings);
        this.clusterId = clusterId;
        endpoint = settings.url;
    }

    String identity() throws Exception {
        var rows = client.query("SELECT hostName(), version()").path("data");
        if (rows.size() != 1) throw new IllegalStateException("CATALOG_SOURCE_IDENTITY_UNAVAILABLE");
        return endpoint + "/" + rows.get(0).get(0).textValue();
    }

    List<TableSchema> tables(String database, List<String> selected) throws Exception {
        var filter = "database=" + literal(database);
        if (!selected.isEmpty())
            filter += " AND name IN (" + String.join(",", selected.stream().map(ClickHouseSnapshotRows::literal).toList()) + ")";
        var rows = client.query("SELECT name, engine, toString(uuid) FROM system.tables WHERE " + filter
                + " AND is_temporary=0 AND engine NOT IN ('View','MaterializedView','LiveView','WindowView')"
                + " ORDER BY name LIMIT " + (TABLE_LIMIT + 1)).path("data");
        if (rows.isEmpty() || rows.size() > TABLE_LIMIT || !selected.isEmpty() && rows.size() != selected.size())
            throw new IllegalStateException("CATALOG_SOURCE_SCOPE_UNAVAILABLE");
        var tables = new ArrayList<TableSchema>();
        for (var row : rows) {
            String engine = row.get(1).textValue();
            if (!ENGINES.contains(engine)) throw new IllegalStateException("CATALOG_SOURCE_TABLE_ENGINE_UNSUPPORTED");
            tables.add(describe(database, row.get(0).textValue(), row.get(2).textValue(), engine));
        }
        return tables;
    }

    private TableSchema describe(String database, String name, String uuid, String engine) throws Exception {
        var table = new TableSchema();
        table.database = database;
        table.name = name;
        table.sourceEngine = "CLICKHOUSE";
        table.id = Codec.sha256(String.join("\n", clusterId, database, name, uuid));
        table.properties.put("clickhouse.engine", engine);
        var rows = client.query("SELECT name,type FROM system.columns WHERE database=" + literal(database)
                + " AND table=" + literal(name) + " ORDER BY position LIMIT " + (COLUMN_LIMIT + 1)).path("data");
        if (rows.isEmpty() || rows.size() > COLUMN_LIMIT)
            throw new IllegalStateException("CATALOG_SOURCE_SCOPE_UNAVAILABLE");
        for (var row : rows) table.columns.add(column(row.get(0).textValue(), row.get(1).textValue()));
        table.validate();
        return table;
    }

    private static TableSchema.Column column(String name, String nativeType) {
        var column = new TableSchema.Column();
        column.name = name;
        column.sourceType = nativeType;
        String type = unwrap(nativeType, "LowCardinality");
        column.nullable = type.startsWith("Nullable(");
        type = unwrap(type, "Nullable");
        if (type.matches("Int(8|16|32|64)") || type.matches("UInt(8|16|32)")) column.type = TableSchema.Type.INT64;
        else if ("UInt64".equals(type)) column.type = TableSchema.Type.UINT64;
        else if (type.startsWith("Decimal(")) {
            String[] parts = unwrap(type, "Decimal").split(",");
            column.type = TableSchema.Type.DECIMAL;
            column.precision = Integer.parseInt(parts[0].trim());
            column.scale = Integer.parseInt(parts[1].trim());
        } else if ("Float32".equals(type)) column.type = TableSchema.Type.FLOAT32;
        else if ("Float64".equals(type)) column.type = TableSchema.Type.FLOAT64;
        else if ("Bool".equals(type)) column.type = TableSchema.Type.BOOLEAN;
        else if ("String".equals(type) || type.startsWith("FixedString(")) column.type = TableSchema.Type.BYTES;
        else if (Set.of("UUID", "IPv4", "IPv6").contains(type) || type.startsWith("Enum")) column.type = TableSchema.Type.STRING;
        else if (Set.of("Date", "Date32").contains(type)) column.type = TableSchema.Type.DATE;
        else if (type.startsWith("DateTime")) {
            column.type = TableSchema.Type.DATETIME;
            column.scale = type.startsWith("DateTime64(") ? Integer.parseInt(
                    unwrap(type, "DateTime64").split(",", 2)[0].trim()) : 0;
            if (column.scale > 6) throw new IllegalStateException("CLICKHOUSE_SOURCE_TIMESTAMP_PRECISION_UNSUPPORTED");
        } else throw new IllegalStateException("CLICKHOUSE_SOURCE_COLUMN_TYPE_UNSUPPORTED");
        return column;
    }

    private static String unwrap(String value, String outer) {
        return value.startsWith(outer + "(") ? value.substring(outer.length() + 1, value.length() - 1) : value;
    }

    private static String expression(TableSchema.Column column) {
        String name = quote(column.name);
        return switch (column.type) {
            case BYTES -> "base64Encode(" + name + ")";
            case DATETIME -> "toString(toTimeZone(" + name + ",'UTC'))";
            default -> "toString(" + name + ")";
        };
    }

    SourceAdapter.Snapshot snapshot(TableSchema expected, SourcePosition baseline) throws Exception {
        var observed = tables(expected.database, List.of(expected.name)).getFirst();
        if (!Codec.encode(expected).equals(Codec.encode(observed)))
            throw new IllegalStateException("SOURCE_SCHEMA_CHANGED_REQUIRES_PLAN");
        String fields = String.join(",", expected.columns.stream().map(ClickHouseSnapshotRows::expression).toList());
        String name = quote(expected.database) + "." + quote(expected.name);
        var response = client.snapshot("SELECT " + fields + " FROM " + name);
        try {
            return new Cursor(JSON.createParser(response), expected.columns.size(), baseline);
        } catch (Exception failure) {
            try { response.close(); } catch (IOException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    static String quote(String name) { return "`" + name.replace("\\", "\\\\").replace("`", "\\`") + "`"; }
    private static String literal(String name) { return "unhex('" + HexFormat.of().formatHex(name.getBytes(StandardCharsets.UTF_8)) + "')"; }
    @Override public void close() { client.close(); }

    private static final class Cursor implements SourceAdapter.Snapshot {
        private final JsonParser parser;
        private final int columns;
        private final SourcePosition baseline;
        private long count;
        private boolean finished;

        Cursor(JsonParser parser, int columns, SourcePosition baseline) throws IOException {
            this.parser = parser;
            this.columns = columns;
            this.baseline = baseline;
            require(parser.nextToken() == JsonToken.START_OBJECT);
            require(parser.nextToken() == JsonToken.FIELD_NAME && "meta".equals(parser.currentName()));
            require(parser.nextToken() == JsonToken.START_ARRAY);
            parser.skipChildren();
            require(parser.nextToken() == JsonToken.FIELD_NAME && "data".equals(parser.currentName()));
            require(parser.nextToken() == JsonToken.START_ARRAY);
        }

        @Override public SourcePosition baseline() { return baseline; }

        @Override public List<List<Cell>> next(int maximumRows) throws IOException {
            var batch = new ArrayList<List<Cell>>();
            while (!finished && batch.size() < maximumRows) {
                var token = parser.nextToken();
                if (token == JsonToken.END_ARRAY) {
                    readFooter();
                    finished = true;
                    break;
                }
                require(token == JsonToken.START_ARRAY);
                var row = new ArrayList<Cell>(columns);
                for (int index = 0; index < columns; index++) {
                    token = parser.nextToken();
                    require(token == JsonToken.VALUE_NULL || token == JsonToken.VALUE_STRING);
                    row.add(Cell.value(token == JsonToken.VALUE_NULL ? null : parser.getText()));
                }
                require(parser.nextToken() == JsonToken.END_ARRAY);
                batch.add(row);
                count++;
            }
            return batch;
        }

        private void readFooter() throws IOException {
            boolean verified = false;
            while (parser.nextToken() == JsonToken.FIELD_NAME) {
                String field = parser.currentName();
                JsonToken token = parser.nextToken();
                if ("rows".equals(field)) {
                    require(!verified && token == JsonToken.VALUE_NUMBER_INT && parser.getLongValue() == count);
                    verified = true;
                } else {
                    require("statistics".equals(field));
                    parser.skipChildren();
                }
            }
            require(verified && parser.currentToken() == JsonToken.END_OBJECT && parser.nextToken() == null);
        }

        private static void require(boolean valid) throws IOException {
            if (!valid) throw new IOException("CLICKHOUSE_SNAPSHOT_RESPONSE_INVALID");
        }

        @Override public void close() throws IOException { parser.close(); }
    }
}
