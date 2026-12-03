package io.github.rivomesh.cdc;

import java.sql.Connection;
import java.sql.SQLException;

/** Oracle 19c+ DDL for the dedicated journal owner in a PDB. */
final class OracleJournalDialect {
    static final String EPOCH_MILLIS = """
            SELECT EXTRACT(DAY FROM elapsed)*86400000 + EXTRACT(HOUR FROM elapsed)*3600000
                 + EXTRACT(MINUTE FROM elapsed)*60000 + FLOOR(EXTRACT(SECOND FROM elapsed)*1000)
            FROM (SELECT (SYS_EXTRACT_UTC(SYSTIMESTAMP)-TIMESTAMP '1970-01-01 00:00:00')
                         DAY(9) TO SECOND AS elapsed FROM DUAL)
            """;

    private OracleJournalDialect() {}

    static boolean canCreateTables(Connection connection) throws SQLException {
        try (var query = connection.createStatement();
             var rows = query.executeQuery("SELECT 1 FROM SESSION_PRIVS WHERE PRIVILEGE='CREATE TABLE'")) {
            return rows.next();
        }
    }

    static void create(Connection connection, String statement, String owner) throws SQLException {
        boolean table = statement.startsWith("CREATE TABLE IF NOT EXISTS ");
        String sql = statement.replace(" IF NOT EXISTS ", " ").replace(" BIGINT", " NUMBER(19,0)")
                .replaceAll(" VARCHAR\\(([0-9]+)\\)", " VARCHAR2($1 CHAR)");
        try (var ddl = connection.createStatement()) {
            ddl.execute(sql);
        } catch (SQLException failure) {
            if (failure.getErrorCode() != 955) throw failure;
            // Refuse same-name views, synonyms and temporary tables.
            if (table) {
                String name = sql.split("\"", 5)[3];
                try (var check = connection.prepareStatement(
                        "SELECT 1 FROM ALL_TABLES WHERE OWNER=? AND TABLE_NAME=? AND TEMPORARY='N'")) {
                    check.setString(1, owner);
                    check.setString(2, name);
                    try (var rows = check.executeQuery()) {
                        if (!rows.next()) throw failure;
                    }
                }
            }
        }
    }
}
