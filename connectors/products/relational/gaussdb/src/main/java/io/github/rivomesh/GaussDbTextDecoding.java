package io.github.rivomesh;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.regex.Pattern;

/** The text tuple format emitted by the centralized B SQL logical decoding function. */
final class GaussDbTextDecoding {
    private static final String RELATION_PART = "(\"[a-z_][a-z0-9_]{0,62}\"|[a-z_][a-z0-9_]{0,62})";
    private static final Pattern HEADER = Pattern.compile("table " + RELATION_PART + "(?:\\.| +)"
            + RELATION_PART + " +(INSERT|UPDATE|DELETE): *");
    private static final Pattern COLUMN = Pattern.compile("(\"(?:[^\"]|\"\")*\"|[\\p{L}_][\\p{L}\\p{N}_$]*)"
            + "\\[([^\\[\\]\\r\\n]+(?:\\[\\])?)]:");
    private static final Pattern UNQUOTED = Pattern.compile("(?i)null|true|false|t|f|[-+]?[0-9]+(\\.[0-9]+)?(?:e[-+]?[0-9]+)?");

    private final String data;
    private int offset;

    private GaussDbTextDecoding(String data, int offset) {
        this.data = data;
        this.offset = offset;
    }

    static GaussDbSqlDecoding.Change change(String data) throws IOException {
        var header = HEADER.matcher(data);
        if (!header.lookingAt()) throw invalid();
        String relation = identifier(header.group(1)) + "." + identifier(header.group(2));
        String operation = header.group(3);
        var frame = new GaussDbTextDecoding(data, header.end());

        List<GaussDbSqlDecoding.Column> before = List.of(), after = List.of();
        if (!"INSERT".equals(operation)) {
            frame.label("old-key:");
            before = frame.tuple();
        }
        if (!"DELETE".equals(operation)) {
            if ("UPDATE".equals(operation) && !frame.label("new-tuple:")) throw invalid();
            if ("INSERT".equals(operation)) frame.label("new-tuple:");
            after = frame.tuple();
        }
        if (frame.offset != data.length()) throw invalid();
        return new GaussDbSqlDecoding.Change(relation, operation, after, before);
    }

    static String literal(String data) throws IOException {
        var field = new GaussDbTextDecoding(data, 0);
        String value = field.value();
        if (field.offset != data.length()) throw invalid();
        return value;
    }

    private boolean label(String prefix) {
        if (!data.startsWith(prefix, offset)) return false;
        offset += prefix.length();
        spaces();
        return true;
    }

    private List<GaussDbSqlDecoding.Column> tuple() throws IOException {
        var result = new ArrayList<GaussDbSqlDecoding.Column>();
        var names = new HashSet<String>();
        var column = COLUMN.matcher(data);
        while (offset < data.length() && column.region(offset, data.length()).lookingAt()) {
            String name = identifier(column.group(1)), type = column.group(2);
            if (!names.add(name)) throw invalid();
            offset = column.end();
            result.add(new GaussDbSqlDecoding.Column(name, type, value()));
            if (offset < data.length() && data.charAt(offset) != ' ') throw invalid();
            spaces();
        }
        return List.copyOf(result);
    }

    private String value() throws IOException {
        if (offset >= data.length()) throw invalid();
        boolean escaped = data.startsWith("E'", offset) || data.startsWith("e'", offset);
        if (escaped || data.charAt(offset) == '\'') {
            offset += escaped ? 2 : 1;
            var result = new StringBuilder();
            while (offset < data.length()) {
                char current = data.charAt(offset++);
                if (current == '\'') {
                    if (offset >= data.length() || data.charAt(offset) != '\'') return result.toString();
                    ++offset;
                } else if (escaped && current == '\\') {
                    if (offset >= data.length() || data.charAt(offset) != '\\') throw invalid();
                    ++offset;
                }
                result.append(current);
            }
            throw invalid();
        }
        int start = offset;
        while (offset < data.length() && data.charAt(offset) != ' ') ++offset;
        var value = data.substring(start, offset);
        if (!UNQUOTED.matcher(value).matches()) throw invalid();
        return "null".equalsIgnoreCase(value) ? null : value;
    }

    private void spaces() {
        while (offset < data.length() && data.charAt(offset) == ' ') ++offset;
    }

    private static String identifier(String value) {
        return value.startsWith("\"") ? value.substring(1, value.length() - 1).replace("\"\"", "\"") : value;
    }

    private static IOException invalid() {
        return new IOException("GAUSSDB_CDC_TEXT_TUPLE_INVALID");
    }
}
