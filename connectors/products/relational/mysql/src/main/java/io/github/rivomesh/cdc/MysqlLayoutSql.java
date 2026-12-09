package io.github.rivomesh.cdc;

import java.sql.Connection;
import java.sql.SQLException;

final class MysqlLayoutSql {
    private MysqlLayoutSql() {}

    static String quote(String identifier) {
        return "`" + identifier.replace("`", "``") + "`";
    }

    static void requireSupportedServer(Connection db, String unsupported) throws SQLException {
        try (var query = db.createStatement(); var rows = query.executeQuery("SELECT VERSION()")) {
            if (!rows.next()) throw new IllegalStateException(unsupported);
            String version = rows.getString(1);
            var match = java.util.regex.Pattern.compile("^(\\d+)\\.(\\d+)\\.(\\d+)").matcher(version);
            if (version.toLowerCase(java.util.Locale.ROOT).contains("mariadb") || !match.find()
                    || Integer.parseInt(match.group(1)) < 8
                    || match.group(1).equals("8") && match.group(2).equals("0") && Integer.parseInt(match.group(3)) < 13)
                throw new IllegalStateException(unsupported);
        }
    }

    static void requireNoDependentViews(Connection db, String schema, String prefix, String dependent) throws SQLException {
        try (var query = db.prepareStatement("""
                SELECT 1 FROM information_schema.VIEW_TABLE_USAGE
                WHERE TABLE_SCHEMA=? AND (@@lower_case_table_names<>0 OR BINARY TABLE_SCHEMA=BINARY ?)
                  AND LEFT(TABLE_NAME,?)=? LIMIT 1
                """)) {
            query.setQueryTimeout(5);
            query.setString(1, schema);
            query.setString(2, schema);
            query.setInt(3, prefix.length());
            query.setString(4, prefix);
            try (var rows = query.executeQuery()) {
                if (rows.next()) throw new IllegalStateException(dependent);
            }
        }
    }

}
