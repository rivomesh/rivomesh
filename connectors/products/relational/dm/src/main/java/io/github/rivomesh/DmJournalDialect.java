package io.github.rivomesh;

import io.github.rivomesh.api.JdbcJournalDialect;
import java.sql.Connection;
import java.sql.SQLException;

public final class DmJournalDialect implements JdbcJournalDialect {
    @Override public String product() { return "DM"; }
    @Override public String textType() { return "CLOB"; }
    @Override public String durableTableQuery() {
        return "SELECT CASE WHEN TEMPORARY='N' THEN 1 ELSE 0 END FROM ALL_TABLES WHERE OWNER=? AND TABLE_NAME=?";
    }

    @Override public String epochMillisQuery() {
        return """
            SELECT CAST(DATEDIFF(DAY, DATE '1970-01-01', CAST(ts AS DATE)) AS BIGINT)*86400000
                + EXTRACT(HOUR FROM ts)*3600000 + EXTRACT(MINUTE FROM ts)*60000
                + FLOOR(EXTRACT(SECOND FROM ts)*1000)
            FROM (SELECT CURRENT_TIMESTAMP AS ts FROM DUAL) clock
            """;
    }

    @Override public boolean matches(Connection connection) throws SQLException {
        return DmConnectionProfile.product(connection);
    }

    @Override public boolean schemaExists(Connection connection, String schema) throws SQLException {
        try (var rows = connection.getMetaData().getSchemas()) {
            while (rows.next()) if (schema.equals(rows.getString("TABLE_SCHEM"))) return true;
            return false;
        }
    }

    @Override public boolean missingTable(SQLException failure) {
        return failure.getErrorCode() == -2106 && "22000".equals(failure.getSQLState());
    }

    @Override public boolean duplicate(SQLException failure) { return failure.getErrorCode() == -6602; }
}
