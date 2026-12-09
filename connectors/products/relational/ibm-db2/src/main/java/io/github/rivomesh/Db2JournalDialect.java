package io.github.rivomesh;

import io.github.rivomesh.api.JdbcJournalDialect;
import java.sql.Connection;
import java.sql.SQLException;

public final class Db2JournalDialect implements JdbcJournalDialect {
    @Override public String product() { return "IBM_DB2"; }
    @Override public String textType() { return "CLOB(16M)"; }
    @Override public String durableTableQuery() {
        return "SELECT CASE WHEN TYPE='T' THEN 1 ELSE 0 END FROM SYSCAT.TABLES WHERE TABSCHEMA=? AND TABNAME=?";
    }

    @Override public String epochMillisQuery() {
        return """
            SELECT (BIGINT(DAYS(t) - DAYS(DATE('1970-01-01'))) * 86400
                + MIDNIGHT_SECONDS(t)) * 1000 + MICROSECOND(t) / 1000
            FROM (VALUES (CURRENT TIMESTAMP - CURRENT TIMEZONE)) AS utc(t)
            """;
    }

    @Override public boolean matches(Connection connection) throws SQLException {
        String version = connection.getMetaData().getDatabaseProductVersion();
        return version != null && version.startsWith("SQL");
    }

    @Override public boolean schemaExists(Connection connection, String schema) throws SQLException {
        try (var query = connection.prepareStatement("SELECT 1 FROM SYSCAT.SCHEMATA WHERE SCHEMANAME=?")) {
            query.setQueryTimeout(5);
            query.setMaxRows(1);
            query.setString(1, schema);
            try (var row = query.executeQuery()) { return row.next(); }
        }
    }

    @Override public boolean missingTable(SQLException failure) {
        return failure.getErrorCode() == -204 && "42704".equals(failure.getSQLState());
    }

    @Override public String updateLock() { return " WITH RS USE AND KEEP UPDATE LOCKS"; }
    @Override public String limit(String rows) { return " FETCH FIRST " + rows + " ROWS ONLY"; }
    @Override public boolean lockLimitedReads() { return false; }

    @Override public String createSql(String sql, String quotedSchema) {
        return sql.replaceFirst("^CREATE TABLE IF NOT EXISTS ", "CREATE TABLE ")
                .replaceFirst("^CREATE INDEX IF NOT EXISTS ", "CREATE INDEX " + quotedSchema + ".");
    }
}
