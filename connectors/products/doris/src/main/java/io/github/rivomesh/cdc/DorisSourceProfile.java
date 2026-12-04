package io.github.rivomesh.cdc;

import java.sql.Connection;
import java.sql.SQLException;

/** Identity probe for Doris source connections using the MySQL JDBC protocol. */
public final class DorisSourceProfile {
    private static final String PREFIX = "doris version doris-";

    private DorisSourceProfile() {}

    public static String version(Connection connection) throws SQLException {
        try (var query = connection.createStatement()) {
            query.setQueryTimeout(5);
            try (var rows = query.executeQuery("SHOW VARIABLES LIKE 'version_comment'")) {
                String comment = rows.next() ? rows.getString(2) : null;
                if (comment == null || !comment.startsWith(PREFIX))
                    throw new IllegalStateException("CONNECTION_PROFILE_MISMATCH");
                return comment.substring(PREFIX.length()).codePoints().filter(code -> code >= 32 && code < 127)
                        .limit(96).collect(StringBuilder::new, StringBuilder::appendCodePoint, StringBuilder::append).toString();
            }
        }
    }
}
