package io.github.rivomesh;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;

/** Session initialization shared by JDBC clients for PostgreSQL-compatible servers. */
public final class PgCompatibleJdbcSession {
    private PgCompatibleJdbcSession() {}

    public static void initialize(Connection connection) throws SQLException {
        try (var session = connection.createStatement()) {
            session.execute("SET TIME ZONE 'UTC'");
            if (!emptyStringIsNull(session)) return;

            String options;
            try (var row = session.executeQuery("SHOW behavior_compat_options")) {
                row.next();
                options = row.getString(1);
            }
            try (var query = connection.prepareStatement("SELECT set_config('behavior_compat_options',?,false)")) {
                query.setString(1, (options == null || options.isEmpty() ? "" : options + ",") + "accept_empty_str");
                try (var ignored = query.executeQuery()) {
                    // Preserve all compatibility options already set by the operator.
                }
            }
            if (emptyStringIsNull(session))
                throw new SQLException("TARGET_EMPTY_STRING_SEMANTICS_UNSUPPORTED", "0A000");
        }
    }

    private static boolean emptyStringIsNull(Statement session) throws SQLException {
        try (var row = session.executeQuery("SELECT CAST('' AS varchar) IS NULL")) {
            row.next();
            return row.getBoolean(1);
        }
    }
}
