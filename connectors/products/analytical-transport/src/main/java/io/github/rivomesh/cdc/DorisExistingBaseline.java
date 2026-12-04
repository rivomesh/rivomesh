package io.github.rivomesh.cdc;

import io.github.rivomesh.api.AnalyticalBaseline;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** Bounded canonical comparison of a retained source snapshot and one operator-mounted Parquet file. */
final class DorisExistingBaseline {
    private static final int MAX_ROWS = 4096;
    private static final int MAX_BYTES = 1024 * 1024;
    private static final String VERSION = "doris-4.1.3-rc02-7126cf65d96";
    static final String CAPTURE = "PARQUET_BASELINE";
    static final String VISIBLE = "PARQUET_VISIBLE";

    record Content(long rows, String digest) {}
    record Cut(String tableId, String schemaSha256, String snapshotId, String positionSha256, long rows) {}
    record Seal(Cut cut, Content content, DorisMaterializer.ParquetBaseline file) {}

    private DorisExistingBaseline() {}

    static void profile(DorisSqlClient sql) throws Exception {
        var nodes = sql.query("SELECT Version FROM FRONTENDS() LIMIT 2");
        if (nodes.size() != 1 || !VERSION.equals(nodes.getFirst().get("Version")))
            throw fail("SERVER_PROFILE_UNSUPPORTED");
        var backends = sql.query("SELECT BackendId,Version,CAST(Alive AS STRING) AS Alive FROM BACKENDS() LIMIT 2");
        if (backends.size() != 1 || !VERSION.equals(backends.getFirst().get("Version")))
            throw fail("SERVER_PROFILE_UNSUPPORTED");
    }

    static Cut cut(TableSchema table, Journal.SnapshotState snapshot) {
        table.validate();
        if (table.primaryKey.size() != 1 || table.columns.size() > 8) throw fail("TABLE_UNSUPPORTED");
        var key = table.columns.get(table.column(table.primaryKey.getFirst()));
        if (key.nullable || key.type != TableSchema.Type.INT64) throw fail("TABLE_UNSUPPORTED");
        for (var column : table.columns) {
            if (column.type != TableSchema.Type.INT64 && column.type != TableSchema.Type.STRING
                    || column.generationKind != null && !column.generationKind.isBlank()
                    || column.generationExpression != null && !column.generationExpression.isBlank())
                throw fail("TABLE_UNSUPPORTED");
        }
        if (snapshot == null || !"COMPLETE".equals(snapshot.state) || !table.id.equals(snapshot.tableId)
                || snapshot.schemaVersion != table.version || snapshot.columnCount != table.columns.size()
                || snapshot.baseline == null || snapshot.snapshotId == null
                || !snapshot.snapshotId.matches("[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}")
                || snapshot.rows < 0 || snapshot.rows > MAX_ROWS || snapshot.nextPart < 0 || snapshot.nextPart > snapshot.rows)
            throw fail("SNAPSHOT_MANIFEST_CHANGED");
        return new Cut(table.id, Codec.sha256(Codec.encode(table)), snapshot.snapshotId, Codec.sha256(Codec.encode(snapshot.baseline)), snapshot.rows);
    }

    static Content source(Journal journal, TableSchema table, Journal.SnapshotState snapshot,
                          AnalyticalBaseline.Health health, AnalyticalBaseline.RowEncoder encoder) throws Exception {
        if (!snapshot.retained) throw fail("SNAPSHOT_ROWS_LOST");
        var result = new ContentBuilder(table, encoder);
        for (int part = 0; part < snapshot.nextPart; part++) {
            health.check();
            var loaded = journal.snapshotParts(snapshot.scope, table.id, snapshot.snapshotId, part, 1);
            if (loaded.size() != 1 || loaded.getFirst().part != part) throw fail("SNAPSHOT_ROWS_LOST");
            for (var row : loaded.getFirst().rows) result.add(row);
        }
        if (result.rows.size() != snapshot.rows) throw fail("SNAPSHOT_MANIFEST_CHANGED");
        return result.finish();
    }

    static Content file(DorisSqlClient sql, DorisMaterializer.ParquetBaseline file, TableSchema table, AnalyticalBaseline.RowEncoder encoder) throws Exception {
        var nodes = sql.query("SELECT BackendId,Version,CAST(Alive AS STRING) AS Alive FROM BACKENDS() LIMIT 2");
        if (nodes.size() != 1 || !Long.toString(file.backendId()).equals(nodes.getFirst().get("BackendId"))
                || !VERSION.equals(nodes.getFirst().get("Version")) || !List.of("1","true").contains(nodes.getFirst().get("Alive")))
            throw fail("BACKEND_CHANGED");
        String scan = "LOCAL(\"file_path\"=\"" + file.file() + "\",\"backend_id\"=\""
                + file.backendId() + "\",\"format\"=\"parquet\")";
        var described = sql.query("DESC FUNCTION " + scan);
        if (described.size() != table.columns.size()) throw fail("SEED_SHAPE_CHANGED");
        for (int i = 0; i < described.size(); i++) {
            var column = table.columns.get(i);
            var nativeColumn = described.get(i);
            String type = nativeColumn.get("Type");
            boolean valid = type != null && (column.type == TableSchema.Type.INT64
                    ? type.equalsIgnoreCase("bigint") : type.equalsIgnoreCase("text") || type.equalsIgnoreCase("string"));
            if (!column.name.equals(nativeColumn.get("Field")) || !valid) throw fail("SEED_SHAPE_CHANGED");
        }
        return data(sql, table, encoder, scan, "");
    }

    static Content data(DorisSqlClient sql, TableSchema table, AnalyticalBaseline.RowEncoder encoder, String relation, String predicate) throws Exception {
        var names = new ArrayList<String>();
        var lengths = new ArrayList<String>();
        var projection = new ArrayList<String>();
        for (int i = 0; i < table.columns.size(); i++) {
            var column = table.columns.get(i);
            String name = DorisRows.q(column.name);
            names.add(name);
            String text = "CAST(" + name + " AS STRING)";
            lengths.add("COALESCE(LENGTH(" + text + "),0)");
            projection.add("CASE WHEN rm_aggregate_bytes>" + MAX_BYTES + " THEN NULL ELSE " + text + " END AS rm_c" + i);
        }
        // Only bounded data are returned, including an explicit overflow indicator even for nullable rows.
        var rows = sql.query("WITH rm_limited_seed AS (SELECT " + String.join(",", names) + " FROM " + relation + predicate
                + " LIMIT " + (MAX_ROWS + 1) + "), rm_measured_seed AS (SELECT rm_limited_seed.*,SUM("
                + String.join("+", lengths) + ") OVER () AS rm_aggregate_bytes FROM rm_limited_seed) SELECT "
                + "CAST(rm_aggregate_bytes AS STRING) AS rm_bytes," + String.join(",", projection) + " FROM rm_measured_seed");
        if (rows.size() > MAX_ROWS) throw fail("ROW_LIMIT");
        var result = new ContentBuilder(table, encoder);
        for (var row : rows) {
            var size = row.get("rm_bytes");
            if (size == null || !size.matches("[0-9]{1,10}") || Long.parseLong(size) > MAX_BYTES) throw fail("ROW_BYTES_LIMIT");
            var cells = new ArrayList<Cell>();
            for (int i = 0; i < table.columns.size(); i++) {
                String alias = "rm_c" + i;
                if (!row.containsKey(alias)) throw fail("SEED_SHAPE_CHANGED");
                cells.add(Cell.value(row.get(alias)));
            }
            result.add(cells);
        }
        return result.finish();
    }

    private static final class ContentBuilder {
        private final TableSchema schema;
        private final AnalyticalBaseline.RowEncoder encoder;
        private final int keyIndex;
        private final Map<Long,String> rows = new TreeMap<>();
        private long bytes;

        ContentBuilder(TableSchema schema, AnalyticalBaseline.RowEncoder encoder) {
            this.encoder = java.util.Objects.requireNonNull(encoder);
            this.schema = schema;
            keyIndex = schema.column(schema.primaryKey.getFirst());
        }

        void add(List<Cell> cells) {
            if (cells.size() != schema.columns.size()) throw fail("SEED_SHAPE_CHANGED");
            for (int i = 0; i < cells.size(); i++) {
                var cell = cells.get(i);
                if (cell == null || !cell.present || cell.value == null && !schema.columns.get(i).nullable)
                    throw fail("SEED_VALUE_INVALID");
            }
            long id;
            try {
                id = Long.parseLong(cells.get(keyIndex).value);
            } catch (NumberFormatException invalid) {
                throw fail("SEED_VALUE_INVALID");
            }
            var canonical = encoder.encode(schema, cells);
            bytes += canonical.getBytes(StandardCharsets.UTF_8).length;
            if (bytes > MAX_BYTES) throw fail("ROW_BYTES_LIMIT");
            if (rows.putIfAbsent(id, canonical) != null) throw fail("DUPLICATE_PRIMARY_KEY");
            if (rows.size() > MAX_ROWS) throw fail("ROW_LIMIT");
        }

        Content finish() {
            return new Content(rows.size(), Codec.sha256(Codec.encode(rows)));
        }
    }

    static IllegalStateException fail(String suffix) {
        return new IllegalStateException("DORIS_PARQUET_BASELINE_" + suffix);
    }
}
