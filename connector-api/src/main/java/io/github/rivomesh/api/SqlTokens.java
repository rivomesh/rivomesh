package io.github.rivomesh.api;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/** Conservative token reader for JDBC statement handling. Incomplete or ambiguous syntax yields no tokens. */
public final class SqlTokens {
    public record Token(String text, int start, int end, int depth) {}

    private SqlTokens() {}

    public static String removeSingleTrailingTerminator(String sql) {
        var words = read(sql, false, false, false);
        if (words.isEmpty()) return sql;
        Token end = words.getLast();
        if (!";".equals(end.text) || end.depth != 0
                || words.stream().filter(token -> token.depth == 0 && ";".equals(token.text)).count() != 1)
            return sql;
        return sql.substring(0, end.start) + sql.substring(end.end);
    }

    public static List<Token> read(String sql, boolean mysql, boolean pg, boolean brackets) {
        List<Token> result = new ArrayList<>();
        int depth = 0;
        for (int pos = 0; pos < sql.length();) {
            int start = pos;
            char value = sql.charAt(pos);
            if (Character.isWhitespace(value)) {
                pos++;
                continue;
            }
            if ((sql.startsWith("--", pos) && (!mysql || pos + 2 == sql.length()
                    || Character.isWhitespace(sql.charAt(pos + 2)) || Character.isISOControl(sql.charAt(pos + 2))))
                    || mysql && value == '#') {
                while (pos < sql.length() && sql.charAt(pos) != '\n' && sql.charAt(pos) != '\r') pos++;
                continue;
            }
            if (sql.startsWith("/*", pos)) {
                if (sql.startsWith("/*!", pos) || sql.regionMatches(true, pos, "/*M!", 0, 4)) return List.of();
                pos = commentEnd(sql, pos, pg || brackets);
                if (pos < 0) return List.of();
                continue;
            }
            String token;
            if (value == '\'' || value == '"' || value == '`' || value == '[' && brackets) {
                // Dialects and session options disagree on backslash escapes and alternate quote syntax.
                if (value == '\'' && !result.isEmpty() && Set.of("Q", "NQ").contains(result.getLast().text)
                        && result.getLast().end == start) return List.of();
                pos = quotedEnd(sql, pos, value == '[' ? ']' : value);
                token = "";
            } else if (value == '$' && pg) {
                int tagEnd = sql.indexOf('$', pos + 1);
                String tag = tagEnd < 0 ? "" : sql.substring(pos + 1, tagEnd);
                if (tagEnd < 0 || !tag.isEmpty() && !tag.matches("[A-Za-z_][A-Za-z_0-9]*")) return List.of();
                String delimiter = sql.substring(pos, tagEnd + 1);
                int end = sql.indexOf(delimiter, tagEnd + 1);
                pos = end < 0 ? -1 : end + delimiter.length();
                token = "";
            } else if (Character.isLetterOrDigit(value) || value == '_') {
                pos++;
                while (pos < sql.length() && (Character.isLetterOrDigit(sql.charAt(pos))
                        || sql.charAt(pos) == '_' || sql.charAt(pos) == '$')) pos++;
                token = sql.substring(start, pos).toUpperCase(Locale.ROOT);
            } else {
                pos++;
                token = String.valueOf(value);
            }
            if (pos < 0) return List.of();
            if (value == ')' && --depth < 0) return List.of();
            result.add(new Token(token, start, pos, depth));
            if (value == '(') depth++;
        }
        return depth == 0 ? result : List.of();
    }

    private static int quotedEnd(String sql, int start, char quote) {
        for (int pos = start + 1; pos < sql.length(); pos++) {
            if (sql.charAt(pos) == '\\') return -1;
            if (sql.charAt(pos) != quote) continue;
            if (pos + 1 == sql.length() || sql.charAt(pos + 1) != quote) return pos + 1;
            pos++;
        }
        return -1;
    }

    private static int commentEnd(String sql, int start, boolean nested) {
        int depth = 1;
        for (int pos = start + 2; pos < sql.length() - 1; pos++) {
            if (sql.startsWith("*/", pos)) {
                if (--depth == 0) return pos + 2;
                pos++;
            } else if (sql.startsWith("/*", pos)) {
                if (!nested) return -1;
                depth++;
                pos++;
            }
        }
        return -1;
    }
}
