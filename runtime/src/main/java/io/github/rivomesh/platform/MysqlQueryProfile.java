package io.github.rivomesh.platform;

import io.github.rivomesh.JdbcConnections;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/** Query admission for an independently provisioned MySQL 8.4 reporting login. */
final class MysqlQueryProfile implements ConnectionQuery.Profile {
    private static final Pattern GRANT = Pattern.compile(
            "GRANT (.+) ON (\\*\\.\\*|`[a-z_][a-z0-9_]{0,62}`\\.(?:\\*|`[a-z_][a-z0-9_]{0,62}`))"
                    + " TO `([a-z_][a-z0-9_]{0,62})`@`[A-Za-z0-9._:%/-]+`");
    private static final String CHECK_ACCOUNT = """
            SELECT @@version LIKE '8.4.%', @@version_comment LIKE 'MySQL%',
                   CAST(DATABASE() AS BINARY) = CAST(? AS BINARY), SUBSTRING_INDEX(CURRENT_USER(), '@', 1) = ?,
                   CURRENT_ROLE() = 'NONE', @@session.transaction_read_only = 1
            """;
    private static final String CHECK_TABLE = """
            SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE, ENGINE
            FROM information_schema.TABLES
            WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
            """;
    private static final String CHECK_COLUMN = """
            SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, CHARACTER_SET_NAME, GENERATION_EXPRESSION
            FROM information_schema.COLUMNS
            WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = ?
            """;

    private final String database;
    private final String login;
    private final String credential;
    private final Map<BoundedSelect.Table, Map<String, BoundedSelect.Column>> tables;
    private final String url;
    private final Map<String, String> properties;
    private final Runnable recheck;

    MysqlQueryProfile(String host, int port, String database, String login, String credential,
                      Path trustStore, String trustStorePassword, String sslMode, boolean allowPublicKeyRetrieval,
                      Map<BoundedSelect.Table, Map<String, BoundedSelect.Column>> tables, Runnable recheck) {
        this.database = database;
        this.login = login;
        this.credential = credential;
        this.tables = tables;
        this.recheck = recheck;
        this.url = "jdbc:mysql://" + host + ":" + port + "/" + database;
        var options = new HashMap<>(Map.ofEntries(
                Map.entry("sslMode", trustStore == null ? sslMode : "VERIFY_IDENTITY"),
                Map.entry("allowPublicKeyRetrieval", Boolean.toString(trustStore == null && allowPublicKeyRetrieval)),
                Map.entry("allowMultiQueries", "false"),
                Map.entry("useServerPrepStmts", "true"),
                Map.entry("characterEncoding", "UTF-8"),
                Map.entry("connectTimeout", "3000"),
                Map.entry("socketTimeout", "4000")));
        if (trustStore != null) {
            options.put("trustCertificateKeyStoreUrl", trustStore.toUri().toString());
            options.put("trustCertificateKeyStoreType", "PKCS12");
            options.put("trustCertificateKeyStorePassword", trustStorePassword);
            options.put("fallbackToSystemTrustStore", "false");
        }
        this.properties = Map.copyOf(options);
    }

    @Override public BoundedSelect parse(String sql, List<?> parameters, int limit) {
        return BoundedSelect.parse(sql, parameters, limit, tables);
    }

    @Override public Connection open() throws SQLException {
        recheck.run();
        return JdbcConnections.open("com.mysql.cj.jdbc.Driver", url, login, credential, properties);
    }

    @Override public String sql(BoundedSelect query) {
        return query.mysqlSql();
    }

    @Override public void secure(Connection connection, ConnectionQuery.Attempt attempt, BoundedSelect query)
            throws SQLException {
        connection.setNetworkTimeout(Runnable::run, 4000);
        connection.setAutoCommit(false);
        execute(connection, attempt, "SET SESSION TRANSACTION READ ONLY");
        execute(connection, attempt, "SET SESSION lock_wait_timeout = 1");
        execute(connection, attempt, "SET SESSION max_execution_time = 3000");
        verifyAccount(connection, attempt);
        verifyGrants(connection, attempt);
        verifyTable(connection, attempt, query.table());
        execute(connection, attempt, "LOCK TABLES " + query.table().mysqlQualified() + " AS q READ");
        // Recheck under the same metadata lock that protects the bounded SELECT from concurrent DDL.
        verifyTable(connection, attempt, query.table());
        try (var statement = connection.prepareStatement(CHECK_COLUMN)) {
            bindTable(statement, query.table());
            for (var column : query.columnTypes().entrySet()) {
                statement.setString(3, column.getKey());
                attempt.use(statement);
                try (var result = statement.executeQuery()) {
                    if (!result.next() || !query.table().schema().equals(result.getString(1))
                            || !query.table().name().equals(result.getString(2)) || !column.getKey().equals(result.getString(3))
                            || !validType(column.getValue(), result.getString(4), result.getString(5), result.getString(6))
                            || !"".equals(result.getString(7)) || result.next()) {
                        throw rejected();
                    }
                }
            }
        }
    }

    private void verifyAccount(Connection connection, ConnectionQuery.Attempt attempt) throws SQLException {
        try (var statement = connection.prepareStatement(CHECK_ACCOUNT)) {
            statement.setString(1, database);
            statement.setString(2, login);
            attempt.use(statement);
            try (var result = statement.executeQuery()) {
                if (!result.next()) throw rejected();
                for (int index = 1; index <= 6; index++) {
                    if (!result.getBoolean(index)) throw rejected();
                }
            }
        }
    }

    private void verifyGrants(Connection connection, ConnectionQuery.Attempt attempt) throws SQLException {
        try (var statement = connection.prepareStatement("SHOW GRANTS FOR CURRENT_USER")) {
            attempt.use(statement);
            try (var result = statement.executeQuery()) {
                boolean lock = false;
                boolean select = false;
                while (result.next()) {
                    var grant = GRANT.matcher(result.getString(1));
                    if (!grant.matches() || !login.equals(grant.group(3))) throw rejected();
                    String object = grant.group(2);
                    if (object.equals("*.*") && grant.group(1).equals("USAGE")) continue;
                    if (object.equals("`" + database + "`.*") && grant.group(1).equals("LOCK TABLES")) {
                        lock = true;
                    } else if (tables.keySet().stream().anyMatch(table -> table.mysqlQualified().equals(object))
                            && grant.group(1).equals("SELECT")) {
                        select = true;
                    } else {
                        throw rejected();
                    }
                }
                if (!lock || !select) throw rejected();
            }
        }
    }

    private static void verifyTable(Connection connection, ConnectionQuery.Attempt attempt, BoundedSelect.Table table)
            throws SQLException {
        try (var statement = connection.prepareStatement(CHECK_TABLE)) {
            bindTable(statement, table);
            attempt.use(statement);
            try (var result = statement.executeQuery()) {
                if (!result.next() || !table.schema().equals(result.getString(1)) || !table.name().equals(result.getString(2))
                        || !"BASE TABLE".equals(result.getString(3)) || !"InnoDB".equals(result.getString(4))
                        || result.next()) throw rejected();
            }
        }
    }

    private static boolean validType(BoundedSelect.Type type, String dataType, String columnType, String characterSet) {
        return switch (type) {
            case BOOLEAN -> "bit(1)".equals(columnType);
            case INTEGER -> "int".equals(dataType) && columnType.matches("int(?:\\([0-9]+\\))?");
            case BIGINT -> "bigint".equals(dataType) && columnType.matches("bigint(?:\\([0-9]+\\))?");
            case TEXT -> "utf8mb4".equals(characterSet)
                    && List.of("char", "varchar", "tinytext", "text", "mediumtext", "longtext").contains(dataType);
        };
    }

    private static void execute(Connection connection, ConnectionQuery.Attempt attempt, String sql) throws SQLException {
        try (var statement = connection.prepareStatement(sql)) {
            attempt.use(statement);
            statement.execute();
        }
    }

    private static void bindTable(PreparedStatement statement, BoundedSelect.Table table) throws SQLException {
        statement.setString(1, table.schema());
        statement.setString(2, table.name());
    }

    private static ConnectionQuery.Failure rejected() {
        return new ConnectionQuery.Failure(ConnectionQuery.Code.PROFILE_REJECTED);
    }
}
