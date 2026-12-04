package io.github.rivomesh.example.csv;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.Reader;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;

import static io.github.rivomesh.example.csv.MountedCsv.blocked;

/** RFC 4180 quoting with the profile's explicit unquoted null marker. */
final class CsvFormat {
    static final int MAX_ROW_BYTES = 128 * 1024;
    static final int MAX_RECORDS = 250_000;
    static final int MAX_KEY_BYTES = 2048;
    private static final int MAX_COLUMNS = 256;
    private static final String NULL = "\\N";

    private CsvFormat() {}

    static Records reader(byte[] bytes) {
        var decoder = StandardCharsets.UTF_8.newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT).onUnmappableCharacter(CodingErrorAction.REPORT);
        return new Records(new BufferedReader(new InputStreamReader(new ByteArrayInputStream(bytes), decoder)));
    }

    static void validateHeader(List<String> columns) {
        if (columns == null || columns.isEmpty() || columns.size() > MAX_COLUMNS
                || columns.stream().anyMatch(name -> name == null || !name.matches("[a-z_][a-z0-9_]{0,62}"))
                || new HashSet<>(columns).size() != columns.size())
            throw new IllegalArgumentException("CSV_HEADER_INVALID");
    }

    static void validateKey(String key) {
        if (key == null || key.isEmpty() || key.getBytes(StandardCharsets.UTF_8).length > MAX_KEY_BYTES)
            throw blocked("CSV_KEY_INVALID");
    }

    static byte[] header(List<String> columns) {
        validateHeader(columns);
        return (String.join(",", columns) + "\r\n").getBytes(StandardCharsets.UTF_8);
    }

    static byte[] encodeRow(List<String> row) {
        validateKey(row.getFirst());
        var result = new StringBuilder();
        for (int index = 0; index < row.size(); index++) {
            if (index > 0) result.append(',');
            String value = row.get(index);
            if (value == null) result.append(NULL);
            else {
                if (value.indexOf('\0') >= 0 || value.length() > MAX_ROW_BYTES) throw blocked("CSV_ROW_INVALID");
                if (value.equals(NULL) || value.isEmpty() || value.indexOf(',') >= 0 || value.indexOf('"') >= 0
                        || value.indexOf('\r') >= 0 || value.indexOf('\n') >= 0)
                    result.append('"').append(value.replace("\"", "\"\"")).append('"');
                else result.append(value);
            }
            if (result.length() > MAX_ROW_BYTES) throw blocked("CSV_ROW_LIMIT");
        }
        byte[] bytes = result.append("\r\n").toString().getBytes(StandardCharsets.UTF_8);
        if (bytes.length > MAX_ROW_BYTES) throw blocked("CSV_ROW_LIMIT");
        return bytes;
    }

    static final class Records implements AutoCloseable {
        private final Reader input;
        private int consumed;

        Records(Reader input) { this.input = input; }

        List<String> header() throws IOException {
            List<String> columns = record(true);
            validateHeader(columns);
            return columns;
        }

        List<String> row(int width) throws IOException {
            List<String> row = record(false);
            if (row == null) return null;
            if (row.size() != width) throw blocked("CSV_ROW_WIDTH_MISMATCH");
            validateKey(row.getFirst());
            return row;
        }

        private int next() throws IOException {
            final int character;
            try { character = input.read(); }
            catch (CharacterCodingException malformed) { throw blocked("CSV_UTF8_INVALID"); }
            if (character == 0) throw blocked("CSV_ROW_INVALID");
            if (character < 0) return character;
            char unit = (char) character;
            if (!Character.isHighSurrogate(unit))
                consumed += Character.isLowSurrogate(unit) ? 4 : unit <= 0x7f ? 1 : unit <= 0x7ff ? 2 : 3;
            if (consumed > MAX_ROW_BYTES) throw blocked("CSV_ROW_LIMIT");
            return character;
        }

        private List<String> record(boolean header) throws IOException {
            consumed = 0;
            int character = next();
            if (header && character == '\uFEFF') {
                consumed = 0;
                character = next();
            }
            if (character < 0) return null;
            var fields = new ArrayList<String>();
            while (true) {
                if (fields.size() >= MAX_COLUMNS) throw blocked("CSV_COLUMN_LIMIT");
                var field = new StringBuilder();
                boolean quoted = character == '"';
                if (quoted) {
                    character = next();
                    while (true) {
                        if (character < 0) throw blocked("CSV_QUOTING_INVALID");
                        if (character != '"') {
                            field.append((char) character);
                            character = next();
                            continue;
                        }
                        character = next();
                        if (character != '"') break;
                        field.append('"');
                        character = next();
                    }
                } else {
                    while (!fieldEnd(character)) {
                        if (character == '"') throw blocked("CSV_QUOTING_INVALID");
                        field.append((char) character);
                        character = next();
                    }
                }
                if (!fieldEnd(character)) throw blocked("CSV_QUOTING_INVALID");
                String text = field.toString();
                fields.add(!quoted && NULL.equals(text) ? null : text);
                if (character != ',') break;
                character = next();
            }
            if (character == '\r' && next() != '\n') throw blocked("CSV_LINE_END_INVALID");
            return Collections.unmodifiableList(fields);
        }

        private static boolean fieldEnd(int character) {
            return character < 0 || character == ',' || character == '\r' || character == '\n';
        }

        @Override public void close() throws IOException { input.close(); }
    }
}
