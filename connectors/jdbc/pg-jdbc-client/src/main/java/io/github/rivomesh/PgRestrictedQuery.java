package io.github.rivomesh;

import io.github.rivomesh.api.RestrictedJdbcQueryProvider;
import org.postgresql.Driver;
import org.postgresql.PGProperty;
import org.postgresql.core.Oid;

import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

/** Shared PG JDBC compiler and session guards. Each provider pins the supported server major. */
public abstract class PgRestrictedQuery implements RestrictedJdbcQueryProvider, RestrictedJdbcQueryProvider.Dialect {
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

    private static final int MAX_SAVED_TABLES = 512;
    private static final int MAX_SAVED_COLUMNS = 32;
    private static final String RELATIONS = """
            FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            JOIN pg_catalog.pg_am am ON am.oid = c.relam
            JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid
            WHERE c.relkind = 'r' AND c.relpersistence = 'p' AND am.amname = 'heap'
                AND NOT c.relrowsecurity AND NOT c.relhasrules AND NOT c.relispartition AND NOT c.relhassubclass
                AND NOT c.relisshared AND c.relchecks = 0
                AND (n.oid >= 16384 OR n.nspname = 'public') AND pg_catalog.left(n.nspname, 3) <> 'pg_'
                AND n.nspname <> 'information_schema'
                AND pg_catalog.current_setting('server_version_num')::int / 10000 = %d
                AND current_user = session_user
                AND n.nspname ~ '^[a-z_][a-z0-9_]{0,62}$' AND c.relname ~ '^[a-z_][a-z0-9_]{0,62}$'
                AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = ''
                AND a.attname ~ '^[a-z_][a-z0-9_]{0,62}$' AND a.atttypid IN (16,20,23,25,1043)
                AND a.attcollation < 16384
                AND pg_catalog.has_schema_privilege(n.oid, 'USAGE')
                AND pg_catalog.has_column_privilege(c.oid, a.attnum, 'SELECT')
                AND NOT EXISTS (
                    SELECT 1 FROM pg_catalog.pg_index i
                    JOIN pg_catalog.pg_class ix ON ix.oid = i.indexrelid
                    JOIN pg_catalog.pg_am ia ON ia.oid = ix.relam
                    WHERE i.indrelid = c.oid AND (i.indexprs IS NOT NULL OR i.indpred IS NOT NULL
                        OR ia.amname <> 'btree' OR EXISTS (
                            SELECT 1 FROM pg_catalog.unnest(i.indclass::pg_catalog.oid[]) AS opclass(oid)
                            WHERE opclass.oid >= 16384
                        ))
                )
            """;

    private final int serverMajor;
    private final String relations;
    private final String columnsSql;

    protected PgRestrictedQuery(int serverMajor, String fixedRelationPredicate) {
        this.serverMajor = serverMajor;
        relations = RELATIONS.formatted(serverMajor) + " AND (" + fixedRelationPredicate + ") ";
        columnsSql = "SELECT n.nspname, c.relname, a.attname, a.atttypid " + relations;
    }

    @Override public boolean supportsSavedQueries() { return true; }

    @Override public Address address(String jdbcUrl) { return parseAddress(jdbcUrl, false); }
    @Override public Address savedAddress(String jdbcUrl) { return parseAddress(jdbcUrl, true); }

    private static Address parseAddress(String jdbcUrl, boolean savedRead) {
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
                || endpoint.getRawFragment() != null || path == null || !path.matches(savedRead ? "/[A-Za-z0-9_][A-Za-z0-9_.-]{0,62}" : "/[a-z_][a-z0-9_]{0,62}"))
            throw new IllegalArgumentException(unsupported);
        var options = new HashMap<String, String>();
        String parameters = endpoint.getRawQuery();
        if (parameters != null) {
            for (String parameter : parameters.split("&", -1)) {
                var parts = parameter.split("=", 2);
                if (parts.length != 2 || options.putIfAbsent(parts[0], parts[1]) != null)
                    throw new IllegalArgumentException(unsupported);
                // open() sets the restricted search path and timeouts itself.
                boolean valid = switch (parts[0]) {
                    case "sslmode" -> true; // validated below
                    case "connectTimeout", "socketTimeout" -> parts[1].matches("[0-9]{1,9}");
                    case "loginTimeout", "prepareThreshold" -> savedRead && parts[1].matches("[0-9]{1,9}");
                    case "currentSchema" -> savedRead && parts[1].matches("[A-Za-z_][A-Za-z0-9_]{0,62}");
                    case "reWriteBatchedInserts", "tcpKeepAlive" -> savedRead && Set.of("true","false").contains(parts[1]);
                    default -> false;
                };
                if (!valid) throw new IllegalArgumentException(unsupported);
            }
        }
        String transport = options.getOrDefault("sslmode", "prefer");
        if (!Set.of("disable", "allow", "prefer", "require", "verify-ca", "verify-full").contains(transport))
            throw new IllegalArgumentException(unsupported);
        return new Address(host.toLowerCase(Locale.ROOT), port, path.substring(1), transport);
    }

    @Override public Connection open(Endpoint endpoint) throws SQLException {
        return open(endpoint, true);
    }

    Connection open(Endpoint endpoint, boolean restrictedSearchPath) throws SQLException {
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
        if (restrictedSearchPath) PGProperty.CURRENT_SCHEMA.set(properties, "pg_catalog");
        PGProperty.LOG_SERVER_ERROR_DETAIL.set(properties, false);
        PGProperty.LOGIN_TIMEOUT.set(properties, 3);
        PGProperty.CONNECT_TIMEOUT.set(properties, 3);
        PGProperty.SOCKET_TIMEOUT.set(properties, RestrictedJdbcQueryProvider.queryTimeoutSeconds() + 1);
        PGProperty.CANCEL_SIGNAL_TIMEOUT.set(properties, 1);
        String url = "jdbc:postgresql://" + endpoint.host() + ":" + endpoint.port() + "/" + endpoint.database();
        return new Driver().connect(url, properties);
    }

    @Override public boolean supportsPgSelect() { return true; }

    @Override public boolean secureAdditional(Connection connection, StatementUse statements, Select select,
                                               boolean savedCredential) throws SQLException {
        if (savedCredential) return lockSaved(connection, statements, select);
        var types = new HashMap<String, Integer>();
        for (Column column : select.columns()) types.put(column.name(), TYPES.get(column.type()).oid());
        return lockChecked(connection, statements, select.schema(), select.table(), types);
    }

    @Override public Dialect dialect() { return this; }

    @Override public List<String> queryDatabases(Connection connection) throws SQLException {
        prepare(connection, statement -> statement.setQueryTimeout(3));
        return PgWorkspaceCatalog.readableDatabases(connection);
    }

    @Override public List<String> querySchemas(Connection connection) throws SQLException {
        prepare(connection, statement -> statement.setQueryTimeout(3));
        var schemas = new ArrayList<String>();
        try (var statement = connection.prepareStatement(
                "SELECT DISTINCT n.nspname " + relations + " ORDER BY n.nspname")) {
            statement.setQueryTimeout(3);
            try (var rows = statement.executeQuery()) {
                while (rows.next()) schemas.add(rows.getString(1));
            }
        } finally {
            connection.rollback();
        }
        return List.copyOf(schemas);
    }

    @Override public List<QueryTable> queryTables(Connection connection, String businessSchema) throws SQLException {
        return queryTables(connection, businessSchema, null);
    }

    @Override public List<QueryTable> queryTables(Connection connection, String businessSchema, String name) throws SQLException {
        prepare(connection, statement -> statement.setQueryTimeout(3));
        var tables = new LinkedHashMap<TableScope, List<Column>>();
        String scope = businessSchema == null ? "" : " AND n.nspname = ?";
        String relation = name == null ? "" : " AND c.relname = ?";
        try (var statement = connection.prepareStatement(columnsSql + scope + relation
                + " ORDER BY n.nspname,c.relname,a.attnum LIMIT " + MAX_SAVED_TABLES * MAX_SAVED_COLUMNS)) {
            statement.setQueryTimeout(3);
            if (businessSchema != null) statement.setString(1, businessSchema);
            if (name != null) statement.setString(businessSchema == null ? 1 : 2, name);
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    var table = new TableScope(rows.getString(1), rows.getString(2));
                    if (!tables.containsKey(table) && tables.size() == MAX_SAVED_TABLES) break;
                    var columns = tables.computeIfAbsent(table, ignored -> new ArrayList<>());
                    if (columns.size() < MAX_SAVED_COLUMNS)
                        columns.add(new Column(rows.getString(3), savedType(rows.getInt(4)), false));
                }
            }
        } finally {
            connection.rollback();
        }
        return tables.entrySet().stream().map(entry ->
                new QueryTable(entry.getKey().schema(), entry.getKey().table(), List.copyOf(entry.getValue()))).toList();
    }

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
        if (connectionRolesOnly()) return false;
        String schema = select.schema();
        String table = select.table();
        var columnTypes = new HashMap<String, Integer>();
        for (Column column : select.columns()) columnTypes.put(column.name(), TYPES.get(column.type()).oid());
        for (Column column : select.predicates()) columnTypes.put(column.name(), TYPES.get(column.type()).oid());
        prepare(connection, statements);
        try (var statement = connection.prepareStatement(CHECK_ACCOUNT)) {
            statement.setString(1, database);
            statement.setString(2, login);
            statements.use(statement);
            try (var result = statement.executeQuery()) {
                if (!result.next() || !result.getBoolean(1)) return false;
            }
        }
        return lockChecked(connection, statements, schema, table, columnTypes);
    }

    private static boolean lockChecked(Connection connection, StatementUse statements, String schema,
                                       String table, Map<String, Integer> columnTypes) throws SQLException {
        if (!checkTable(connection, statements, schema, table, columnTypes)) return false;
        // Prevent table-level DDL races while projecting rows. A plain SELECT uses the same lock mode.
        execute(connection, statements, "LOCK TABLE ONLY " + quote(schema) + "." + quote(table) + " IN ACCESS SHARE MODE NOWAIT");
        return checkTable(connection, statements, schema, table, columnTypes);
    }

    @Override public boolean secureSavedConnection(Connection connection, StatementUse statements, String database,
                                                   String login, Select select, Set<TableScope> allowedTables) throws SQLException {
        prepare(connection, statements);
        try (var statement = connection.prepareStatement("""
                SELECT current_database()::text = ? AND session_user::text = ? AND current_user = session_user
                    AND current_setting('server_version_num')::int / 10000 = ?
                    AND current_setting('server_encoding') = 'UTF8'
                    AND current_setting('transaction_read_only') = 'on'
                """)) {
            statement.setString(1, database);
            statement.setString(2, login);
            statement.setInt(3, serverMajor);
            statements.use(statement);
            try (var rows = statement.executeQuery()) {
                if (!rows.next() || !rows.getBoolean(1)) return false;
            }
        }
        return lockSaved(connection, statements, select);
    }

    private boolean lockSaved(Connection connection, StatementUse statements, Select select) throws SQLException {
        if (!checkSavedTable(connection, statements, select)) return false;
        execute(connection, statements, "LOCK TABLE ONLY " + quote(select.schema()) + "." + quote(select.table())
                + " IN ACCESS SHARE MODE NOWAIT");
        return checkSavedTable(connection, statements, select);
    }

    private static void prepare(Connection connection, StatementUse statements) throws SQLException {
        connection.setNetworkTimeout(Runnable::run, (RestrictedJdbcQueryProvider.queryTimeoutSeconds() + 1) * 1000);
        connection.setAutoCommit(false);
        execute(connection, statements, "SET TRANSACTION READ ONLY");
        execute(connection, statements, "SET LOCAL search_path TO pg_catalog");
        execute(connection, statements, "SET LOCAL statement_timeout TO '" + RestrictedJdbcQueryProvider.queryTimeoutSeconds() + "s'");
        execute(connection, statements, "SET LOCAL lock_timeout TO '1s'");
        execute(connection, statements, "SET LOCAL idle_in_transaction_session_timeout TO '5s'");
        execute(connection, statements, "SET LOCAL row_security TO off");
    }

    private boolean checkSavedTable(Connection connection, StatementUse statements, Select select) throws SQLException {
        var columns = new HashMap<String, Type>();
        select.columns().forEach(column -> columns.put(column.name(), column.type()));
        select.predicates().forEach(column -> columns.put(column.name(), column.type()));
        try (var statement = connection.prepareStatement(columnsSql + " AND n.nspname = ? AND c.relname = ?")) {
            statement.setString(1, select.schema());
            statement.setString(2, select.table());
            statements.use(statement);
            try (var rows = statement.executeQuery()) {
                while (rows.next()) columns.remove(rows.getString(3), savedType(rows.getInt(4)));
            }
        }
        return columns.isEmpty();
    }

    private static Type savedType(int oid) {
        return switch (oid) {
            case Oid.BOOL -> Type.BOOLEAN;
            case Oid.INT4 -> Type.INTEGER;
            case Oid.INT8 -> Type.BIGINT;
            case Oid.TEXT, Oid.VARCHAR -> Type.TEXT;
            default -> throw new IllegalArgumentException("Unsupported PostgreSQL query column");
        };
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
