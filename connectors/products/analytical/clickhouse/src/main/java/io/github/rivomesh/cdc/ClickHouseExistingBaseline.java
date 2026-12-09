package io.github.rivomesh.cdc;

import io.github.rivomesh.api.AnalyticalBaseline;

import com.fasterxml.jackson.databind.JsonNode;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;

import static io.github.rivomesh.cdc.ClickHouseMaterializer.literal;
import static io.github.rivomesh.cdc.ClickHouseMaterializer.q;

/** The immutable baseline remains in a native read-only local Backup database. */
final class ClickHouseExistingBaseline {
    private static final int MAX_ROWS = 4096;
    private static final long MAX_ROW_BYTES = 1024L * 1024;
    private static final String PREFIX = "CLICKHOUSE_BACKUP_BASELINE_";
    private static final String VERSION = "25.8.33.6";
    private static final String UUID = "[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}";
    private static final Pattern LOCAL_POLICY = Pattern.compile("__database_backup_config_([A-Za-z0-9_]{1,128})_File\\('([A-Za-z0-9][A-Za-z0-9_.-]{0,127})'\\)\\)");

    record Seed(String serverUuid, String backupUuid, String policy, String definitionSha256) { }
    record Content(long rows, String sha256) { }
    record Seal(String tableId, String schemaSha256, String snapshotId, String positionSha256, Content content, Seed seed) { }

    private ClickHouseExistingBaseline() { }

    static void checkNames(String database, String table) {
        if (database == null || table == null || !database.matches("[A-Za-z0-9_]{1,128}")
                || !table.matches("[A-Za-z0-9_]{1,128}")) throw fail("IDENTIFIER_INVALID");
    }

    static void checkTable(TableSchema table) {
        table.validate();
        if (table.columns.size() > 8 || table.primaryKey.size() != 1) throw fail("TABLE_UNSUPPORTED");
        var key = table.columns.get(table.column(table.primaryKey.getFirst()));
        if (key.type != TableSchema.Type.INT64 || key.nullable) throw fail("TABLE_UNSUPPORTED");
        for (var column : table.columns) {
            if (!(column.type == TableSchema.Type.INT64 || column.type == TableSchema.Type.STRING)
                    || column.generationExpression != null && !column.generationExpression.isBlank()
                    || column.generationKind != null && !column.generationKind.isBlank())
                throw fail("TABLE_UNSUPPORTED");
        }
    }

    static Seed observe(ClickHouseHttpClient client, String database, String table, TableSchema schema) throws Exception {
        checkNames(database, table);
        checkTable(schema);
        var profile = single(client, "SELECT version(),toString(serverUUID())", 2);
        if (!VERSION.equals(profile.get(0).asText()) || !uuid(profile.get(1).asText())) throw fail("PROFILE_UNSUPPORTED");
        String db = literal(database), name = literal(table);
        var dbProfile = single(client, "SELECT engine FROM system.databases WHERE name=" + db, 1);
        if (!"Backup".equals(dbProfile.get(0).asText())) throw fail("READ_ONLY_SEED_REQUIRED");
        var relation = single(client, "SELECT engine,storage_policy,create_table_query FROM system.tables WHERE database="
                + db + " AND name=" + name, 3);
        String policy = relation.get(1).asText(), definition = relation.get(2).asText();
        var local = LOCAL_POLICY.matcher(policy);
        if (!"MergeTree".equals(relation.get(0).asText()) || definition.isBlank() || !local.matches())
            throw fail("LOCAL_BACKUP_REQUIRED");
        var backupName = "File('" + local.group(2) + "')";
        JsonNode completed = client.query("SELECT toString(id) FROM system.backup_log WHERE name=" + literal(backupName)
                + " AND status='BACKUP_CREATED' GROUP BY id LIMIT 2").path("data");
        var identity = completed.size() == 1 ? completed.get(0).path(0).asText() : "";
        if (!uuid(identity)) throw fail("BACKUP_IDENTITY_REQUIRED");
        var columns = client.query("SELECT name,type,default_kind,default_expression FROM system.columns WHERE database="
                + db + " AND table=" + name + " ORDER BY position LIMIT 9").path("data");
        if (columns.size() != schema.columns.size()) throw fail("SEED_SHAPE_CHANGED");
        for (int i = 0; i < columns.size(); i++) {
            var expected = schema.columns.get(i);
            var actual = columns.get(i);
            if (actual.size() != 4 || !expected.name.equals(actual.path(0).asText())
                    || !ClickHouseRowBinary.type(expected).equals(actual.path(1).asText())
                    || !actual.path(2).asText().isEmpty() || !actual.path(3).asText().isEmpty())
                throw fail("SEED_SHAPE_CHANGED");
        }
        return new Seed(profile.get(1).asText(), identity, policy, Codec.sha256(definition));
    }

    static Content seedContent(ClickHouseHttpClient client, String database, String object, TableSchema table, AnalyticalBaseline.RowEncoder encoder) throws Exception {
        var projection = table.columns.stream().map(column -> (column.type == TableSchema.Type.INT64 ? "toString(" : "hex(")
                + q(column.name) + ")").toList();
        var data = client.query("SELECT " + String.join(",", projection) + " FROM " + q(database) + "." + q(object)
                + " ORDER BY " + q(table.primaryKey.getFirst()) + " LIMIT " + (MAX_ROWS + 1)).path("data");
        if (data.size() > MAX_ROWS) throw fail("ROW_LIMIT");
        var values = new TreeMap<Long, String>();
        long bytes = 0;
        for (JsonNode row : data) {
            if (row.size() != table.columns.size()) throw fail("SEED_SHAPE_CHANGED");
            var cells = new ArrayList<Cell>();
            for (int i = 0; i < row.size(); i++) {
                var value = row.get(i);
                if (value.isNull()) cells.add(Cell.value(null));
                else {
                    if (!value.isTextual()) throw fail("SEED_VALUE_INVALID");
                    String text = value.asText();
                    if (table.columns.get(i).type == TableSchema.Type.STRING)
                        text = StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                                .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(HexFormat.of().parseHex(text))).toString();
                    cells.add(Cell.value(text));
                }
            }
            bytes = add(values, table, cells, bytes, encoder);
        }
        return content(values);
    }

    static Content sourceContent(Journal journal, TableSchema table, Journal.SnapshotState snapshot,
                                 AnalyticalBaseline.Health health, AnalyticalBaseline.RowEncoder encoder) throws Exception {
        requireManifest(table, snapshot);
        if (!snapshot.retained) throw fail("SNAPSHOT_ROWS_LOST");
        var values = new TreeMap<Long, String>();
        long bytes = 0;
        for (int part = 0; part < snapshot.nextPart; part++) {
            health.check();
            var loaded = journal.snapshotParts(snapshot.scope, table.id, snapshot.snapshotId, part, 1);
            if (loaded.size() != 1 || loaded.getFirst().part != part) throw fail("SNAPSHOT_ROWS_LOST");
            for (var row : loaded.getFirst().rows) {
                bytes = add(values, table, row, bytes, encoder);
                if (values.size() > MAX_ROWS) throw fail("ROW_LIMIT");
            }
        }
        if (values.size() != snapshot.rows) throw fail("SNAPSHOT_MANIFEST_CHANGED");
        return content(values);
    }

    static Seal seal(TableSchema table, Journal.SnapshotState snapshot, Seed seed, Content content) {
        requireManifest(table, snapshot);
        if (content.rows() != snapshot.rows) throw fail("CONTENT_MISMATCH");
        return new Seal(table.id, Codec.sha256(Codec.encode(table)), snapshot.snapshotId,
                Codec.sha256(Codec.encode(snapshot.baseline)), content, seed);
    }

    private static void requireManifest(TableSchema table, Journal.SnapshotState snapshot) {
        if (snapshot == null || !"COMPLETE".equals(snapshot.state) || !table.id.equals(snapshot.tableId)
                || snapshot.schemaVersion != table.version || snapshot.columnCount != table.columns.size()
                || snapshot.baseline == null || snapshot.snapshotId == null || !uuid(snapshot.snapshotId)
                || snapshot.rows < 0 || snapshot.rows > MAX_ROWS || snapshot.nextPart < 0 || snapshot.nextPart > snapshot.rows)
            throw fail("SNAPSHOT_MANIFEST_CHANGED");
    }

    private static long add(Map<Long, String> rows, TableSchema table, List<Cell> row, long bytes, AnalyticalBaseline.RowEncoder encoder) {
        if (row.stream().filter(cell -> cell != null && cell.value != null).mapToLong(cell -> cell.value.length()).sum() > MAX_ROW_BYTES)
            throw fail("ROW_BYTES_LIMIT");
        String encoded = encoder.encode(table, row);
        bytes += encoded.getBytes(StandardCharsets.UTF_8).length;
        if (bytes > MAX_ROW_BYTES) throw fail("ROW_BYTES_LIMIT");
        int keyIndex = table.column(table.primaryKey.getFirst());
        for (int i = 0; i < row.size(); i++) if (row.get(i).value == null && !table.columns.get(i).nullable)
            throw fail("SEED_VALUE_INVALID");
        long key = new BigDecimal(row.get(keyIndex).value).longValueExact();
        if (rows.putIfAbsent(key, encoded) != null) throw fail("DUPLICATE_PRIMARY_KEY");
        return bytes;
    }

    private static Content content(Map<Long, String> rows) {
        return new Content(rows.size(), Codec.sha256(Codec.encode(rows)));
    }

    private static JsonNode single(ClickHouseHttpClient client, String sql, int columns) throws Exception {
        JsonNode data = client.query(sql).path("data");
        if (data.size() != 1 || data.get(0).size() != columns) throw fail("SEED_IDENTITY_REQUIRED");
        return data.get(0);
    }

    private static boolean uuid(String value) {
        return value.matches(UUID) && !"00000000-0000-0000-0000-000000000000".equals(value);
    }

    static IllegalStateException fail(String suffix) { return new IllegalStateException(PREFIX + suffix); }
}
