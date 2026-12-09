package io.github.rivomesh.oracle;

import io.github.rivomesh.api.JdbcJournalDialect;

import java.sql.Connection;
import java.sql.SQLException;

/** Oracle 19c+ DDL for the dedicated journal owner in a PDB. */
public final class OracleJournalDialect implements JdbcJournalDialect {
    private static final String EPOCH_MILLIS = """
            SELECT EXTRACT(DAY FROM elapsed)*86400000 + EXTRACT(HOUR FROM elapsed)*3600000
                 + EXTRACT(MINUTE FROM elapsed)*60000 + FLOOR(EXTRACT(SECOND FROM elapsed)*1000)
            FROM (SELECT (SYS_EXTRACT_UTC(SYSTIMESTAMP)-TIMESTAMP '1970-01-01 00:00:00')
                         DAY(9) TO SECOND AS elapsed FROM DUAL)
            """;

    @Override public String product() { return "ORACLE"; }
    @Override public String legacyDriver() { return OracleConnection.DRIVER; }
    @Override public boolean matches(Connection connection) throws SQLException {
        return "Oracle".equalsIgnoreCase(connection.getMetaData().getDatabaseProductName());
    }
    @Override public String textType() { return "CLOB"; }
    @Override public String epochMillisQuery() { return EPOCH_MILLIS; }
    @Override public String durableTableQuery() {
        return "SELECT CASE WHEN TEMPORARY='N' THEN 1 ELSE 0 END FROM ALL_TABLES WHERE OWNER=? AND TABLE_NAME=?";
    }
    @Override public boolean schemaExists(Connection connection, String schema) { return true; }
    @Override public boolean createsNamespace() { return false; }
    @Override public boolean releasesSavepoints() { return false; }
    @Override public boolean lockLimitedReads() { return false; }
    @Override public int consistentReadIsolation() { return Connection.TRANSACTION_SERIALIZABLE; }
    @Override public String identityPayloadLength() { return "payload_bytes"; }
    @Override public String limit(String rows) { return " FETCH FIRST " + rows + " ROWS ONLY"; }
    @Override public boolean duplicate(SQLException failure) { return failure.getErrorCode() == 1; }
    @Override public boolean missingTable(SQLException failure) { return failure.getErrorCode() == 942; }

    @Override public void validateNamespace(String namespace, String username) {
        if (!namespace.matches("[A-Z][A-Z0-9_]{0,62}") || !namespace.equalsIgnoreCase(username))
            throw new IllegalArgumentException("ORACLE_JOURNAL_OWNER_REQUIRED");
    }

    @Override public void checkConnection(Connection connection, String namespace) throws SQLException {
        OracleConnection.check(connection);
        try (var query = connection.createStatement();
             var rows = query.executeQuery("SELECT SYS_CONTEXT('USERENV','SESSION_USER') FROM DUAL")) {
            if (!rows.next() || !namespace.equals(rows.getString(1)))
                throw new IllegalArgumentException("ORACLE_JOURNAL_OWNER_REQUIRED");
        }
    }

    @Override public void checkProvisioning(Connection connection) throws SQLException {
        try (var query = connection.createStatement();
             var rows = query.executeQuery("SELECT 1 FROM SESSION_PRIVS WHERE PRIVILEGE='CREATE TABLE'")) {
            if (!rows.next()) throw new IllegalStateException("ORACLE_JOURNAL_CREATE_TABLE_REQUIRED");
        }
    }

    @Override public boolean createObject(Connection connection, String statement, String owner) throws SQLException {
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
        return true;
    }
}
