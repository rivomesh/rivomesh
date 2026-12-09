package io.github.rivomesh.cdc;

import io.github.rivomesh.api.AnalyticalBaseline;

import java.nio.ByteBuffer;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributeView;
import java.nio.file.attribute.BasicFileAttributes;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.security.MessageDigest;
import java.util.*;

final class Gbase8aExistingExport {
    static final String ENGINE = "9.5.3.28.12509af275af";
    static final String CAPTURE = "SEALED_EXPORT";
    static final String HISTORY_NONCE = "EXPORT_HISTORY_OWNER";
    static final String HISTORY_ID = "EXPORT_HISTORY_ID";
    static final String VISIBLE = "EXPORT_VISIBLE";
    private static final int MAX_ROWS = 4096;
    private static final int MAX_BYTES = 1024 * 1024;

    record Content(int rows, String digest) {}
    record Cut(String tableId, String schemaSha256, String snapshotId, String positionSha256, long rows) {}
    record Seal(Cut cut, Content content, Gbase8aMaterializer.ExportBaseline export, long ledgerId) {}

    private Gbase8aExistingExport() { }

    static Cut cut(TableSchema table, Journal.SnapshotState snapshot) {
        table.validate();
        var key = table.primaryKey.size() == 1 ? table.columns.get(table.column(table.primaryKey.getFirst())) : null;
        if (key == null || key.type != TableSchema.Type.INT64 || key.nullable || table.columns.size() > 8)
            throw fail("TABLE_UNSUPPORTED");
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
            throw fail("CUT_INVALID");
        return new Cut(table.id, Codec.sha256(Codec.encode(table)), snapshot.snapshotId,
                Codec.sha256(Codec.encode(snapshot.baseline)), snapshot.rows);
    }

    static Content source(Journal journal, TableSchema table, Journal.SnapshotState snapshot,
                          AnalyticalBaseline.Health health, AnalyticalBaseline.RowEncoder encoder) throws Exception {
        if (!snapshot.retained) throw fail("SOURCE_ROWS_LOST");
        var rows = new Rows(table, encoder);
        for (int part = 0; part < snapshot.nextPart; part++) {
            health.check();
            var selected = journal.snapshotParts(snapshot.scope, table.id, snapshot.snapshotId, part, 1);
            if (selected.size() != 1 || selected.getFirst().part != part) throw fail("SOURCE_ROWS_LOST");
            for (var row : selected.getFirst().rows) rows.add(row);
        }
        var content = rows.content();
        if (content.rows() != snapshot.rows) throw fail("CUT_INVALID");
        return content;
    }

    static Content file(Gbase8aMaterializer.ExportBaseline export, TableSchema table, AnalyticalBaseline.RowEncoder encoder) throws Exception {
        String configured = System.getenv(Gbase8aMaterializer.EXPORT_BASELINE_DIRECTORY_ENV);
        if (configured == null || configured.isBlank()) throw fail("SEED_DIRECTORY_REQUIRED");
        Path path = Path.of(configured);
        if (!path.isAbsolute() || !path.equals(path.normalize()) || path.getNameCount() == 0)
            throw fail("SEED_DIRECTORY_INVALID");
        byte[] bytes;
        try (var directory = Files.newDirectoryStream(path.getRoot())) {
            if (!(directory instanceof SecureDirectoryStream<Path> secure)) throw fail("SEED_DIRECTORY_UNSUPPORTED");
            bytes = anchored(secure, path, 0, Path.of(export.file()));
        }
        if (!export.sha256().equals(HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes))))
            throw fail("FILE_CHANGED");
        var rows = new Rows(table, encoder);
        if (bytes.length == 0) return rows.content();
        String encoded = StandardCharsets.US_ASCII.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                .decode(ByteBuffer.wrap(bytes)).toString();
        if (!encoded.endsWith("\n")) throw fail("FILE_FORMAT_INVALID");
        for (String line : encoded.substring(0, encoded.length()-1).split("\n", -1)) {
            String[] fields = line.split("\\|", -1);
            if (fields.length != table.columns.size()) throw fail("FILE_FORMAT_INVALID");
            var cells = new ArrayList<Cell>();
            for (int i = 0; i < fields.length; i++) {
                String field = fields[i];
                if (field.equals("N")) cells.add(Cell.value(null));
                else if (table.columns.get(i).type == TableSchema.Type.INT64 && integer(field)) cells.add(Cell.value(field));
                else if (table.columns.get(i).type == TableSchema.Type.STRING && field.matches("S([0-9A-F]{2})*"))
                    cells.add(Cell.value(StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                            .decode(ByteBuffer.wrap(HexFormat.of().parseHex(field.substring(1)))).toString()));
                else throw fail("FILE_FORMAT_INVALID");
            }
            rows.add(cells);
        }
        return rows.content();
    }

    private static byte[] anchored(SecureDirectoryStream<Path> directory, Path root, int offset, Path name) throws Exception {
        if (offset < root.getNameCount()) {
            try (var next = directory.newDirectoryStream(root.getName(offset), LinkOption.NOFOLLOW_LINKS)) {
                return anchored(next, root, offset+1, name);
            }
        }
        if (!Files.getFileStore(root).isReadOnly()) throw fail("SEED_DIRECTORY_WRITABLE");
        var attributes = directory.getFileAttributeView(name, BasicFileAttributeView.class, LinkOption.NOFOLLOW_LINKS);
        if (attributes == null) throw fail("FILE_UNSUPPORTED");
        BasicFileAttributes original = attributes.readAttributes();
        if (!original.isRegularFile() || original.size() > MAX_BYTES || original.fileKey() == null) throw fail("FILE_UNSUPPORTED");
        try (var channel = directory.newByteChannel(name, Set.of(StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS));
             var stream = java.nio.channels.Channels.newInputStream(channel)) {
            byte[] bytes = stream.readNBytes(MAX_BYTES + 1);
            var observed = attributes.readAttributes();
            if (bytes.length > MAX_BYTES || observed.size() != bytes.length || !original.fileKey().equals(observed.fileKey()))
                throw fail("FILE_CHANGED");
            return bytes;
        }
    }

    static Content data(ResultSet result, TableSchema table, AnalyticalBaseline.RowEncoder encoder) throws SQLException {
        var rows = new Rows(table, encoder);
        while (result.next()) {
            var row = new ArrayList<Cell>();
            for (int i = 1; i <= table.columns.size(); i++) row.add(Cell.value(result.getString(i)));
            rows.add(row);
        }
        return rows.content();
    }

    private static boolean integer(String value) {
        return value != null && value.matches("-?(0|[1-9][0-9]{0,18})");
    }

    private static final class Rows {
        private final TableSchema table;
        private final int keyColumn;
        private final Map<Long,String> values = new TreeMap<>();
        private long bytes;
        private final AnalyticalBaseline.RowEncoder encoder;

        Rows(TableSchema table, AnalyticalBaseline.RowEncoder encoder) {
            this.encoder = encoder;
            this.table = table;
            keyColumn = table.column(table.primaryKey.getFirst());
        }
        void add(List<Cell> cells) {
            if (cells.size() != table.columns.size()) throw fail("FILE_SHAPE_CHANGED");
            for (int i=0; i<cells.size(); i++) {
                if (cells.get(i)==null || !cells.get(i).present || cells.get(i).value==null && !table.columns.get(i).nullable)
                    throw fail("ROW_VALUE_INVALID");
            }
            long key;
            try { key=Long.parseLong(cells.get(keyColumn).value); }
            catch (NumberFormatException invalid) { throw fail("ROW_VALUE_INVALID"); }
            var encoded=encoder.encode(table,cells);
            bytes+=encoded.getBytes(StandardCharsets.UTF_8).length;
            if(bytes>MAX_BYTES || values.size()>=MAX_ROWS)throw fail("ROW_LIMIT");
            if(values.putIfAbsent(key,encoded)!=null)throw fail("DUPLICATE_PRIMARY_KEY");
        }
        Content content(){return new Content(values.size(),Codec.sha256(Codec.encode(values)));}
    }

    static IllegalStateException fail(String reason) { return new IllegalStateException("GBASE8A_SEALED_EXPORT_" + reason); }
}
