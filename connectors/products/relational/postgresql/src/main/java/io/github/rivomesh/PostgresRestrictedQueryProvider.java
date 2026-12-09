package io.github.rivomesh;

import io.github.rivomesh.api.RestrictedJdbcQueryProvider;
import org.postgresql.Driver;
import org.postgresql.PGProperty;
import org.postgresql.core.Oid;

import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

/** Native query compilation and session guards for a provisioned PostgreSQL 17 reporting login. */
public final class PostgresRestrictedQueryProvider implements RestrictedJdbcQueryProvider, RestrictedJdbcQueryProvider.Dialect {
    private record NativeType(int oid, String name) {}

    private static final Map<Type, NativeType> TYPES = Map.of(
            Type.BOOLEAN, new NativeType(Oid.BOOL, "bool"),
            Type.INTEGER, new NativeType(Oid.INT4, "int4"),
            Type.BIGINT, new NativeType(Oid.INT8, "int8"),
            Type.TEXT, new NativeType(Oid.TEXT, "text"));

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

    @Override public String product() { return "POSTGRESQL"; }

    @Override public Address address(String jdbcUrl) {
        final String unsupported = "CONNECTION_QUERY_PROFILE_ENDPOINT_UNSUPPORTED";
        if (jdbcUrl == null || !jdbcUrl.startsWith("jdbc:postgresql://"))
            throw new IllegalArgumentException(unsupported);
        URI endpoint;
        try {
            endpoint = URI.create(jdbcUrl.substring("jdbc:".length()));
        } catch (IllegalArgumentException malformed) {
            throw new IllegalArgumentException(unsupported);
        }
        String host = endpoint.getHost();
        String path = endpoint.getRawPath();
        int specifiedPort = endpoint.getPort();
        int port = specifiedPort < 0 ? 5432 : specifiedPort;
        String authority = host + (specifiedPort < 0 ? "" : ":" + specifiedPort);
        if (host == null || !host.matches("[A-Za-z0-9][A-Za-z0-9.-]{0,252}")
                || !authority.equals(endpoint.getRawAuthority()) || port < 1 || port > 65535
                || endpoint.getRawFragment() != null || path == null || !path.matches("/[a-z_][a-z0-9_]{0,62}"))
            throw new IllegalArgumentException(unsupported);
        var options = new HashMap<String, String>();
        String parameters = endpoint.getRawQuery();
        if (parameters != null) {
            for (String parameter : parameters.split("&", -1)) {
                var parts = parameter.split("=", 2);
                if (parts.length != 2 || !Set.of("connectTimeout", "socketTimeout", "sslmode").contains(parts[0])
                        || options.putIfAbsent(parts[0], parts[1]) != null
                        || (parts[0].endsWith("Timeout") && !parts[1].matches("[0-9]{1,9}")))
                    throw new IllegalArgumentException(unsupported);
            }
        }
        String transport = options.getOrDefault("sslmode", "prefer");
        if (!Set.of("disable", "allow", "prefer", "require", "verify-ca", "verify-full").contains(transport))
            throw new IllegalArgumentException(unsupported);
        return new Address(host.toLowerCase(Locale.ROOT), port, path.substring(1), transport);
    }

    @Override public Connection open(Endpoint endpoint) throws SQLException {
        if (endpoint.host() == null || !endpoint.host().matches("[a-zA-Z0-9][a-zA-Z0-9.-]{0,252}") || endpoint.port() < 1 || endpoint.port() > 65535
                || endpoint.credential() == null || endpoint.credential().isEmpty()) {
            throw new IllegalArgumentException("Invalid PostgreSQL query endpoint");
        }
        var properties = new Properties();
        PGProperty.USER.set(properties, endpoint.login());
        PGProperty.PASSWORD.set(properties, endpoint.credential());
        PGProperty.SSL_MODE.set(properties, endpoint.sslMode());
        PGProperty.GSS_ENC_MODE.set(properties, "disable");
        if (endpoint.rootCertificatePath() != null) PGProperty.SSL_ROOT_CERT.set(properties, endpoint.rootCertificatePath());
        else if (endpoint.sslMode().startsWith("verify-")) PGProperty.SSL_FACTORY.set(properties, "org.postgresql.ssl.DefaultJavaSSLFactory");
        PGProperty.APPLICATION_NAME.set(properties, endpoint.application());
        PGProperty.CURRENT_SCHEMA.set(properties, "pg_catalog");
        PGProperty.LOG_SERVER_ERROR_DETAIL.set(properties, false);
        PGProperty.LOGIN_TIMEOUT.set(properties, 3);
        PGProperty.CONNECT_TIMEOUT.set(properties, 3);
        PGProperty.SOCKET_TIMEOUT.set(properties, 4);
        PGProperty.CANCEL_SIGNAL_TIMEOUT.set(properties, 1);
        String url = "jdbc:postgresql://" + endpoint.host() + ":" + endpoint.port() + "/" + endpoint.database();
        return new Driver().connect(url, properties);
    }

    @Override public Dialect dialect() { return this; }

    @Override public String compile(Select select) {
        var projections = select.columns().stream().map(column -> {
            if (column.redacted()) return "NULL::pg_catalog.text";
            String qualified = "q." + quote(column.name());
            if (column.type() == Type.TEXT)
                return "pg_catalog.left(" + qualified + ", " + (select.textCodePoints() + 1) + ")";
            return qualified + "::pg_catalog.text";
        }).toList();
        var predicates = select.predicates().stream().map(column -> {
            String qualified = "q." + quote(column.name());
            if (column.type() == Type.TEXT) qualified += " COLLATE pg_catalog.\"C\"";
            return qualified + " OPERATOR(pg_catalog.=) ?::pg_catalog." + TYPES.get(column.type()).name();
        }).toList();
        String where = predicates.isEmpty() ? "" : " WHERE " + String.join(" AND ", predicates);
        return "SELECT " + String.join(", ", projections) + " FROM ONLY " + quote(select.schema()) + "."
                + quote(select.table()) + " q" + where + " LIMIT ?";
    }

    @Override
    public boolean secure(Connection connection, StatementUse statements, String database, String login,
                          Select select) throws SQLException {
        String schema = select.schema();
        String table = select.table();
        var columnTypes = new HashMap<String, Integer>();
        for (Column column : select.columns()) columnTypes.put(column.name(), TYPES.get(column.type()).oid());
        for (Column column : select.predicates()) columnTypes.put(column.name(), TYPES.get(column.type()).oid());
        connection.setNetworkTimeout(Runnable::run, 4000);
        connection.setAutoCommit(false);
        execute(connection, statements, "SET TRANSACTION READ ONLY");
        execute(connection, statements, "SET LOCAL search_path TO pg_catalog");
        execute(connection, statements, "SET LOCAL statement_timeout TO '3s'");
        execute(connection, statements, "SET LOCAL lock_timeout TO '1s'");
        execute(connection, statements, "SET LOCAL idle_in_transaction_session_timeout TO '5s'");
        execute(connection, statements, "SET LOCAL row_security TO off");
        try (var statement = connection.prepareStatement(CHECK_ACCOUNT)) {
            statement.setString(1, database);
            statement.setString(2, login);
            statements.use(statement);
            try (var result = statement.executeQuery()) {
                if (!result.next() || !result.getBoolean(1)) return false;
            }
        }
        if (!checkTable(connection, statements, schema, table, columnTypes)) return false;
        // Prevent table-level DDL races while projecting rows. A plain SELECT uses the same lock mode.
        execute(connection, statements, "LOCK TABLE ONLY " + quote(schema) + "." + quote(table) + " IN ACCESS SHARE MODE NOWAIT");
        return checkTable(connection, statements, schema, table, columnTypes);
    }

    private static void execute(Connection connection, StatementUse statements, String sql) throws SQLException {
        try (var statement = connection.prepareStatement(sql)) {
            statements.use(statement);
            statement.execute();
        }
    }

    private static boolean checkTable(Connection connection, StatementUse statements, String schema, String table,
                                      Map<String, Integer> columns) throws SQLException {
        String[] requested = columns.keySet().toArray(String[]::new);
        var names = connection.createArrayOf("name", requested);
        try (var statement = connection.prepareStatement(CHECK_TABLE)) {
            statement.setString(1, schema);
            statement.setString(2, table);
            statement.setArray(3, names);
            statements.use(statement);
            var actual = new HashMap<String, Integer>();
            try (var result = statement.executeQuery()) {
                while (result.next()) actual.put(result.getString(1), result.getInt(2));
            }
            return columns.equals(actual);
        } finally {
            names.free();
        }
    }
    private static String quote(String name) {
        return "\"" + name.replace("\"", "\"\"") + "\"";
    }
}
