package io.github.rivomesh.platform;

import io.github.rivomesh.JdbcConnections;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Verified native SQL Server 2025 read admission for a separate database reporting login. */
final class SqlServerQueryProfile implements ConnectionQuery.Profile {
    private static final String DRIVER = "com.microsoft.sqlserver.jdbc.SQLServerDriver";
    private static final String CHECK_IDENTITY = """
            SELECT DB_NAME(), ORIGINAL_LOGIN(), SUSER_SNAME(), USER_NAME(),
                   CONVERT(int, SERVERPROPERTY('ProductMajorVersion'))
            WHERE NOT EXISTS (SELECT 1 FROM sys.login_token WHERE type IN ('SERVER ROLE', 'WINDOWS GROUP') AND name <> 'public')
              AND NOT EXISTS (SELECT 1 FROM sys.user_token WHERE type IN ('DATABASE ROLE', 'WINDOWS GROUP') AND name <> 'public')
              AND NOT EXISTS (SELECT 1 FROM sys.fn_my_permissions(NULL, 'SERVER')
                              WHERE permission_name NOT IN ('CONNECT SQL', 'VIEW ANY DATABASE'))
              AND NOT EXISTS (SELECT 1 FROM sys.fn_my_permissions(NULL, 'DATABASE')
                              WHERE permission_name NOT IN ('CONNECT', 'VIEW ANY COLUMN ENCRYPTION KEY DEFINITION',
                                                           'VIEW ANY COLUMN MASTER KEY DEFINITION'))
            """;
    private static final String CHECK_OBJECT = """
            SELECT t.object_id, s.name, t.name FROM sys.tables AS t
            JOIN sys.schemas AS s ON s.schema_id = t.schema_id
            WHERE s.name = ? AND t.name = ? AND t.is_ms_shipped = 0 AND t.is_memory_optimized = 0
              AND t.temporal_type = 0 AND t.ledger_type = 0 AND t.is_external = 0 AND t.is_node = 0 AND t.is_edge = 0
              AND NOT EXISTS (SELECT 1 FROM sys.security_predicates AS policy WHERE policy.target_object_id = t.object_id)
            """;
    private static final String CHECK_PRIVILEGES = """
            SELECT HAS_PERMS_BY_NAME(?, 'OBJECT', 'SELECT')
            WHERE NOT EXISTS (SELECT 1 FROM sys.fn_my_permissions(?, 'OBJECT') WHERE permission_name <> 'SELECT')
            """;
    private static final String CHECK_COLUMN = """
            SELECT name, system_type_id FROM sys.columns
            WHERE object_id = ? AND name = ? AND user_type_id = system_type_id
              AND is_computed = 0 AND is_hidden = 0 AND encryption_type IS NULL
            """;

    private final String database;
    private final String login;
    private final String credential;
    private final Map<BoundedSelect.Table, Map<String, BoundedSelect.Column>> tables;
    private final String url;
    private final Map<String, String> properties;
    private final Runnable recheck;

    SqlServerQueryProfile(String host, int port, String database, String login, String credential,
                          Path trustStore, String trustStorePassword, String encryption, boolean trustServerCertificate,
                          Map<BoundedSelect.Table, Map<String, BoundedSelect.Column>> tables, Runnable recheck) {
        this.database = database;
        this.login = login;
        this.credential = credential;
        this.tables = tables;
        this.recheck = recheck;
        this.url = "jdbc:sqlserver://" + host + ":" + port + ";databaseName=" + database;
        var options = new HashMap<>(Map.ofEntries(
                Map.entry("encrypt", trustStore == null ? encryption : "true"),
                Map.entry("trustServerCertificate", Boolean.toString(trustStore == null && trustServerCertificate)),
                Map.entry("sendStringParametersAsUnicode", "true"),
                Map.entry("loginTimeout", "3"),
                Map.entry("socketTimeout", "4000"),
                Map.entry("cancelQueryTimeout", "2"),
                Map.entry("applicationName", "rivomesh-connection-query")));
        if (trustStore != null) {
            options.put("trustStore", trustStore.toString());
            options.put("trustStoreType", "PKCS12");
            options.put("trustStorePassword", trustStorePassword);
        }
        this.properties = Map.copyOf(options);
    }

    static boolean driverAvailable() {
        try {
            Class.forName(DRIVER, false, SqlServerQueryProfile.class.getClassLoader());
            return true;
        } catch (ClassNotFoundException | LinkageError unavailable) {
            return false;
        }
    }

    @Override public BoundedSelect parse(String sql, List<?> parameters, int limit) {
        return BoundedSelect.parse(sql, parameters, limit, tables);
    }

    @Override public Connection open() throws SQLException {
        recheck.run();
        return JdbcConnections.open(DRIVER, url, login, credential, properties);
    }

    @Override public String sql(BoundedSelect query) { return query.sqlServerSql(); }

    @Override public void bind(BoundedSelect query, PreparedStatement statement) throws SQLException {
        query.bindSqlServer(statement);
    }

    @Override public void secure(Connection connection, ConnectionQuery.Attempt attempt, BoundedSelect query)
            throws SQLException {
        connection.setNetworkTimeout(Runnable::run, 4000);
        connection.setAutoCommit(false);
        execute(connection, attempt, "SET LOCK_TIMEOUT 1000");
        verifyIdentity(connection, attempt);
        verifyPrivileges(connection, attempt, query.table());
        int object = verifyTable(connection, attempt, query.table());
        // Retain a shared table lock until the bounded result is read and the transaction is rolled back.
        try (var statement = connection.prepareStatement("SELECT TOP (1) 1 FROM " + query.table().sqlServerQualified()
                + " WITH (TABLOCK, HOLDLOCK)")) {
            attempt.use(statement);
            try (var ignored = statement.executeQuery()) { /* Acquires the lock without reading business values. */ }
        }
        if (object != verifyTable(connection, attempt, query.table())) throw rejected();
        verifyColumns(connection, attempt, object, query.columnTypes());
    }

    private void verifyIdentity(Connection connection, ConnectionQuery.Attempt attempt) throws SQLException {
        try (var statement = connection.prepareStatement(CHECK_IDENTITY)) {
            attempt.use(statement);
            try (var result = statement.executeQuery()) {
                if (!result.next() || !database.equals(result.getString(1)) || !login.equals(result.getString(2))
                        || !login.equals(result.getString(3)) || !login.equals(result.getString(4)) || result.getInt(5) != 17
                        || result.next()) throw rejected();
            }
        }
    }

    private static void verifyPrivileges(Connection connection, ConnectionQuery.Attempt attempt, BoundedSelect.Table table)
            throws SQLException {
        try (var statement = connection.prepareStatement(CHECK_PRIVILEGES)) {
            statement.setNString(1, table.sqlServerQualified());
            statement.setNString(2, table.sqlServerQualified());
            attempt.use(statement);
            try (var result = statement.executeQuery()) {
                if (!result.next() || result.getInt(1) != 1 || result.next()) throw rejected();
            }
        }
    }

    private static int verifyTable(Connection connection, ConnectionQuery.Attempt attempt, BoundedSelect.Table table) throws SQLException {
        try (var statement = connection.prepareStatement(CHECK_OBJECT)) {
            statement.setNString(1, table.schema());
            statement.setNString(2, table.name());
            attempt.use(statement);
            try (var result = statement.executeQuery()) {
                if (!result.next() || !table.schema().equals(result.getString(2)) || !table.name().equals(result.getString(3)))
                    throw rejected();
                int id = result.getInt(1);
                if (result.next()) throw rejected();
                return id;
            }
        }
    }

    private static void verifyColumns(Connection connection, ConnectionQuery.Attempt attempt, int object,
                                      Map<String, BoundedSelect.Type> columns) throws SQLException {
        try (var statement = connection.prepareStatement(CHECK_COLUMN)) {
            statement.setInt(1, object);
            for (var column : columns.entrySet()) {
                statement.setNString(2, column.getKey());
                attempt.use(statement);
                try (var result = statement.executeQuery()) {
                    if (!result.next() || !column.getKey().equals(result.getString(1))
                            || result.getInt(2) != nativeType(column.getValue()) || result.next()) throw rejected();
                }
            }
        }
    }

    private static int nativeType(BoundedSelect.Type type) {
        return switch (type) {
            case BOOLEAN -> 104;
            case INTEGER -> 56;
            case BIGINT -> 127;
            case TEXT -> 231;  // nvarchar
        };
    }

    private static void execute(Connection connection, ConnectionQuery.Attempt attempt, String sql) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            attempt.use(statement);
            statement.execute();
        }
    }

    private static ConnectionQuery.Failure rejected() {
        return new ConnectionQuery.Failure(ConnectionQuery.Code.PROFILE_REJECTED);
    }
}
