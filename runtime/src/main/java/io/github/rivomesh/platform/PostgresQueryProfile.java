package io.github.rivomesh.platform;

import org.postgresql.Driver;
import org.postgresql.PGProperty;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;

/**
 * Trusted provisioning for a PostgreSQL 17 reporting database and its dedicated query login.
 * Provision the login with SELECT on the reporting tables, without other object grants or ownership.
 * A trusted DBA manages the reporting schema, database extensions, and credentials.
 */
final class PostgresQueryProfile implements ConnectionQuery.Profile {
    @FunctionalInterface
    interface Connector {
        Connection open() throws SQLException;
    }

    private static final String CHECK_ACCOUNT = """
            SELECT current_database()::text = ? AND session_user::text = ? AND current_user = session_user
                AND current_setting('server_version_num')::int BETWEEN 170000 AND 179999
                AND current_setting('server_encoding') = 'UTF8'
                AND current_setting('transaction_read_only') = 'on'
                AND r.rolcanlogin AND NOT (r.rolsuper OR r.rolcreatedb OR r.rolcreaterole
                                          OR r.rolreplication OR r.rolbypassrls)
                AND NOT has_database_privilege(current_database(), 'CREATE,TEMP')
                AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_auth_members m WHERE m.member = r.oid)
                AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_namespace n WHERE has_schema_privilege(n.oid, 'CREATE'))
            FROM pg_catalog.pg_roles r WHERE r.rolname = session_user
            """;

    private static final String CHECK_TABLE = """
            SELECT a.attname, a.atttypid
            FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            JOIN pg_catalog.pg_am am ON am.oid = c.relam
            JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid
            WHERE n.nspname = ? AND c.relname = ? AND a.attnum > 0 AND NOT a.attisdropped
                AND a.attgenerated = '' AND a.attname = ANY(?::pg_catalog.name[])
                AND c.relkind = 'r' AND c.relpersistence = 'p' AND am.amname = 'heap'
                AND NOT c.relrowsecurity AND NOT c.relhasrules AND NOT c.relhasindex
                AND NOT c.relispartition AND NOT c.relhassubclass AND c.relchecks = 0
                AND c.relowner <> (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = session_user)
                AND has_table_privilege(c.oid, 'SELECT')
                AND NOT has_table_privilege(c.oid, 'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER,MAINTAIN')
                AND NOT has_any_column_privilege(c.oid, 'INSERT,UPDATE,REFERENCES')
            """;

    private final String database;
    private final String login;
    private final Map<BoundedSelect.Table, Map<String, BoundedSelect.Column>> tables;
    private final Connector connector;

    PostgresQueryProfile(String database, String login, Map<BoundedSelect.Table, Map<String, BoundedSelect.Column>> tables,
                         Connector connector) {
        if (!BoundedSelect.identifier(database) || !BoundedSelect.identifier(login) || tables.isEmpty()) {
            throw new IllegalArgumentException("Invalid PostgreSQL query profile");
        }
        var copy = new HashMap<BoundedSelect.Table, Map<String, BoundedSelect.Column>>();
        tables.forEach((table, columns) -> {
            if (table == null || columns.isEmpty() || columns.keySet().stream().anyMatch(name -> !BoundedSelect.identifier(name))) {
                throw new IllegalArgumentException("Invalid PostgreSQL query table profile");
            }
            copy.put(table, Map.copyOf(columns));
        });
        this.database = database;
        this.login = login;
        this.tables = Map.copyOf(copy);
        this.connector = Objects.requireNonNull(connector);
    }

    static PostgresQueryProfile tls(String host, int port, String database, String login, String password,
                                    String rootCertificatePath,
                                    Map<BoundedSelect.Table, Map<String, BoundedSelect.Column>> tables) {
        return new PostgresQueryProfile(database, login, tables, () -> openTls(host, port, database, login, password,
                rootCertificatePath, "rivomesh-connection-query"));
    }

    static Connection openTls(String host, int port, String database, String login, String password,
                              String rootCertificatePath, String application) throws SQLException {
        return open(host, port, database, login, password, rootCertificatePath, "verify-full", application);
    }

    static Connection openQuery(String host, int port, String database, String login, String password,
                                java.nio.file.Path rootCertificate, String sslMode) throws SQLException {
        String application = "rivomesh-connection-query";
        if (rootCertificate != null)
            return openTls(host, port, database, login, password, rootCertificate.toString(), application);
        return open(host, port, database, login, password, null, sslMode, application);
    }

    private static Connection open(String host, int port, String database, String login, String password,
                                   String rootCertificatePath, String sslMode, String application) throws SQLException {
        if (host == null || !host.matches("[a-zA-Z0-9][a-zA-Z0-9.-]{0,252}") || port < 1 || port > 65535
                || password == null || password.isEmpty()) {
            throw new IllegalArgumentException("Invalid PostgreSQL query endpoint");
        }
        var properties = new Properties();
        PGProperty.USER.set(properties, login);
        PGProperty.PASSWORD.set(properties, password);
        PGProperty.SSL_MODE.set(properties, sslMode);
        PGProperty.GSS_ENC_MODE.set(properties, "disable");
        if (rootCertificatePath != null) PGProperty.SSL_ROOT_CERT.set(properties, rootCertificatePath);
        else if (sslMode.startsWith("verify-")) PGProperty.SSL_FACTORY.set(properties, "org.postgresql.ssl.DefaultJavaSSLFactory");
        PGProperty.APPLICATION_NAME.set(properties, application);
        PGProperty.CURRENT_SCHEMA.set(properties, "pg_catalog");
        PGProperty.LOG_SERVER_ERROR_DETAIL.set(properties, false);
        PGProperty.LOGIN_TIMEOUT.set(properties, 3);
        PGProperty.CONNECT_TIMEOUT.set(properties, 3);
        PGProperty.SOCKET_TIMEOUT.set(properties, 4);
        PGProperty.CANCEL_SIGNAL_TIMEOUT.set(properties, 1);
        String url = "jdbc:postgresql://" + host + ":" + port + "/" + database;
        return new Driver().connect(url, properties);
    }

    @Override public BoundedSelect parse(String sql, List<?> parameters, int limit) {
        return BoundedSelect.parse(sql, parameters, limit, tables);
    }

    @Override public String sql(BoundedSelect query) {
        return query.sql();
    }

    @Override public Connection open() throws SQLException {
        return connector.open();
    }

    @Override public void secure(Connection connection, ConnectionQuery.Attempt attempt, BoundedSelect query) throws SQLException {
        connection.setNetworkTimeout(Runnable::run, 4000);
        connection.setAutoCommit(false);
        execute(connection, attempt, "SET TRANSACTION READ ONLY");
        execute(connection, attempt, "SET LOCAL search_path TO pg_catalog");
        execute(connection, attempt, "SET LOCAL statement_timeout TO '3s'");
        execute(connection, attempt, "SET LOCAL lock_timeout TO '1s'");
        execute(connection, attempt, "SET LOCAL idle_in_transaction_session_timeout TO '5s'");
        execute(connection, attempt, "SET LOCAL row_security TO off");
        try (var statement = connection.prepareStatement(CHECK_ACCOUNT)) {
            statement.setString(1, database);
            statement.setString(2, login);
            attempt.use(statement);
            try (var result = statement.executeQuery()) {
                if (!result.next() || !result.getBoolean(1)) throw new ConnectionQuery.Failure(ConnectionQuery.Code.PROFILE_REJECTED);
            }
        }
        checkTable(connection, attempt, query);
        // Prevent table-level DDL races while projecting rows. A plain SELECT uses the same lock mode.
        execute(connection, attempt, "LOCK TABLE ONLY " + query.table().qualified() + " IN ACCESS SHARE MODE NOWAIT");
        checkTable(connection, attempt, query);
    }

    private static void execute(Connection connection, ConnectionQuery.Attempt attempt, String sql) throws SQLException {
        try (var statement = connection.prepareStatement(sql)) {
            attempt.use(statement);
            statement.execute();
        }
    }

    private static void checkTable(Connection connection, ConnectionQuery.Attempt attempt, BoundedSelect query) throws SQLException {
        var columns = query.requiredColumns();
        String[] requested = columns.keySet().toArray(String[]::new);
        var names = connection.createArrayOf("name", requested);
        try (var statement = connection.prepareStatement(CHECK_TABLE)) {
            statement.setString(1, query.table().schema());
            statement.setString(2, query.table().name());
            statement.setArray(3, names);
            attempt.use(statement);
            var actual = new HashMap<String, Integer>();
            try (var result = statement.executeQuery()) {
                while (result.next()) actual.put(result.getString(1), result.getInt(2));
            }
            if (!columns.equals(actual)) throw new ConnectionQuery.Failure(ConnectionQuery.Code.PROFILE_REJECTED);
        } finally {
            names.free();
        }
    }
}
