package io.github.rivomesh.example.csv;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class CsvFormatTest {
    @Test void preservesUtf8QuotesNewlinesAndDistinctNulls() throws Exception {
        String source = "\uFEFFid,empty,optional,literal,note\r\n1,\"\",\\N,\"\\N\",\"你好,😀 \"\"quoted\"\"\r\nand more\"\r\n";
        try (var records = CsvFormat.reader(source.getBytes(StandardCharsets.UTF_8))) {
            assertEquals(List.of("id", "empty", "optional", "literal", "note"), records.header());
            var expected = Arrays.asList("1", "", null, "\\N", "你好,😀 \"quoted\"\r\nand more");
            assertEquals(expected, records.row(5));
            assertNull(records.row(5));
            String encoded = source.substring(source.indexOf('\n') + 1);
            assertArrayEquals(encoded.getBytes(StandardCharsets.UTF_8), CsvFormat.encodeRow(expected));
        }
    }

    @Test void supportsLfAndFinalRecordWithoutTerminator() throws Exception {
        try (var records = CsvFormat.reader("id,note\nfirst,\nlast,\"end\"".getBytes(StandardCharsets.UTF_8))) {
            assertEquals(List.of("id", "note"), records.header());
            assertEquals(List.of("first", ""), records.row(2));
            assertEquals(List.of("last", "end"), records.row(2));
            assertNull(records.row(2));
        }
    }

    @Test void refusesBadInputWithSpecificCodes() throws Exception {
        assertBadRow("a,\"unfinished", 2, "CSV_QUOTING_INVALID");
        assertBadRow("a,\"closed\"tail", 2, "CSV_QUOTING_INVALID");
        assertBadRow("a,many,columns", 2, "CSV_ROW_WIDTH_MISMATCH");
        assertBadRow("\\N,missing", 2, "CSV_KEY_INVALID");
        assertBadRow("a,standalone_cr\ra,foo", 2, "CSV_LINE_END_INVALID");
        assertBadRow("a,\0", 2, "CSV_ROW_INVALID");
        try (var records = CsvFormat.reader(new byte[]{(byte) 0xc0, (byte) 0x80})) {
            assertEquals("CSV_UTF8_INVALID", assertThrows(IllegalStateException.class, records::header).getMessage());
        }
    }

    @Test void rejectsDuplicateHeadersAndBoundsEncodedRecords() throws Exception {
        try (var records = CsvFormat.reader("id,id\n".getBytes(StandardCharsets.UTF_8))) {
            assertEquals("CSV_HEADER_INVALID", assertThrows(IllegalArgumentException.class, records::header).getMessage());
        }
        assertEquals("CSV_ROW_LIMIT", assertThrows(IllegalStateException.class,
                () -> CsvFormat.encodeRow(List.of("k", "😀".repeat(40_000)))).getMessage());
        assertBadRow("a," + "😀".repeat(40_000), 2, "CSV_ROW_LIMIT");
    }

    private static void assertBadRow(String row, int width, String code) throws Exception {
        try (var records = CsvFormat.reader(row.getBytes(StandardCharsets.UTF_8))) {
            assertEquals(code, assertThrows(IllegalStateException.class, () -> records.row(width)).getMessage());
        }
    }
}
