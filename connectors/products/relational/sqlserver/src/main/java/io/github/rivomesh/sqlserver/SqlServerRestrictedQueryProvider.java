package io.github.rivomesh.sqlserver;

import io.github.rivomesh.api.RestrictedJdbcQueryProvider;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

public final class SqlServerRestrictedQueryProvider implements RestrictedJdbcQueryProvider, RestrictedJdbcQueryProvider.Dialect {
    private static final Pattern ENDPOINT = Pattern.compile(
            "jdbc:sqlserver://([A-Za-z0-9][A-Za-z0-9.-]{0,252})(?::([0-9]{1,5}))?;databaseName=([A-Za-z_][A-Za-z0-9_]{0,62})(?:;(.+))?");
    private static final Set<String> JDBC_OPTIONS = Set.of("loginTimeout", "socketTimeout", "encrypt", "trustServerCertificate");
    private static final String ENDPOINT_UNSUPPORTED = "CONNECTION_QUERY_PROFILE_ENDPOINT_UNSUPPORTED";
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

    @Override public boolean supportsSavedQueries() { return true; }

    private static final String VISIBLE_TABLES = """
            FROM sys.tables t JOIN sys.schemas s ON s.schema_id=t.schema_id
            WHERE t.is_ms_shipped=0 AND t.is_memory_optimized=0 AND t.temporal_type=0 AND t.ledger_type=0
              AND t.is_external=0 AND t.is_node=0 AND t.is_edge=0
              AND s.name NOT IN ('sys','INFORMATION_SCHEMA')
              AND HAS_PERMS_BY_NAME(QUOTENAME(s.name)+'.'+QUOTENAME(t.name),'OBJECT','SELECT')=1
              AND NOT EXISTS (SELECT 1 FROM sys.security_predicates p WHERE p.target_object_id=t.object_id)
            """;

    @Override public List<String> querySchemas(Connection connection) throws SQLException {
        var schemas = new ArrayList<String>();
        try (var statement = connection.prepareStatement("SELECT DISTINCT TOP (512) s.name " + VISIBLE_TABLES + " ORDER BY s.name")) {
            statement.setQueryTimeout(RestrictedJdbcQueryProvider.queryTimeoutSeconds());
            try (var rows = statement.executeQuery()) {
                while (rows.next()) if (RestrictedJdbcQueryProvider.catalogIdentifier(rows.getString(1))) schemas.add(rows.getString(1));
            }
        }
        return List.copyOf(schemas);
    }

    @Override public List<QueryTable> queryTables(Connection connection, String schema) throws SQLException {
        return queryTables(connection, schema, null);
    }

    @Override public List<QueryTable> queryTables(Connection connection, String schema, String table) throws SQLException {
        if (!RestrictedJdbcQueryProvider.catalogIdentifier(schema) || !allowedSchema(schema)) return List.of();
        var sql = "WITH visible AS (SELECT t.object_id,t.name " + VISIBLE_TABLES
                + " AND s.name=?" + (table == null ? "" : " AND t.name=?") + """
                )
                SELECT TOP (16384) v.name,c.name,c.system_type_id
                FROM visible v JOIN sys.columns c ON v.object_id=c.object_id
                WHERE c.user_type_id=c.system_type_id AND c.is_computed=0 AND c.is_hidden=0 AND c.encryption_type IS NULL
                ORDER BY v.name,c.column_id
                """;
        var tables = new LinkedHashMap<String,List<Column>>();
        try (var statement = connection.prepareStatement(sql)) {
            statement.setQueryTimeout(RestrictedJdbcQueryProvider.queryTimeoutSeconds());
            statement.setNString(1, schema);
            if (table != null) statement.setNString(2, table);
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    String name = rows.getString(1), column = rows.getString(2);
                    if (!RestrictedJdbcQueryProvider.catalogIdentifier(name) || !RestrictedJdbcQueryProvider.catalogIdentifier(column)) continue;
                    for (var type : Type.values()) {
                        if (nativeType(type) != rows.getInt(3)) continue;
                        tables.computeIfAbsent(name, ignored -> new ArrayList<>()).add(new Column(column,type,false));
                        break;
                    }
                }
            }
        }
        return tables.entrySet().stream().map(e -> new QueryTable(schema,e.getKey(),List.copyOf(e.getValue()))).toList();
    }

    @Override public boolean queryTimedOut(SQLException failure) {
        return failure.getErrorCode() == 1222;
    }

    @Override public String product() { return "SQLSERVER"; }
    @Override public Dialect dialect() { return this; }
    @Override public boolean allowedSchema(String schema) { return !"sys".equals(schema); }

    @Override public TrustFormat trustFormat() { return TrustFormat.KEYSTORE; }

    @Override public Address savedAddress(String jdbcUrl) {
        if (jdbcUrl == null) throw new IllegalArgumentException(ENDPOINT_UNSUPPORTED);
        // Accept an optional trailing separator and a databaseName in any position.
        String[] parts = jdbcUrl.split(";", -1);
        String database = null;
        boolean unicodeSeen = false;
        var options = new StringBuilder();
        for (int i = 1; i < parts.length; i++) {
            String part = parts[i];
            if (part.isEmpty() && i == parts.length - 1) break;
            if (part.startsWith("databaseName=")) {
                if (database != null) throw new IllegalArgumentException(ENDPOINT_UNSUPPORTED);
                database = part;
            } else if (part.matches("sendStringParametersAsUnicode=(true|false)")) {
                if (unicodeSeen) throw new IllegalArgumentException(ENDPOINT_UNSUPPORTED);
                unicodeSeen = true; // open() always uses Unicode parameters
            } else options.append(';').append(part);
        }
        if (database == null) throw new IllegalArgumentException(ENDPOINT_UNSUPPORTED);
        return address(parts[0] + ";" + database + options);
    }

    @Override public Address address(String jdbcUrl) {
        if (jdbcUrl == null) throw new IllegalArgumentException(ENDPOINT_UNSUPPORTED);
        var match = ENDPOINT.matcher(jdbcUrl);
        if (!match.matches()) throw new IllegalArgumentException(ENDPOINT_UNSUPPORTED);
        int port = match.group(2) == null ? 1433 : Integer.parseInt(match.group(2));
        String database = match.group(3);
        if (port < 1 || port > 65535 || List.of("master", "msdb", "model", "tempdb").contains(database.toLowerCase(Locale.ROOT)))
            throw new IllegalArgumentException(ENDPOINT_UNSUPPORTED);
        var options = new HashMap<String, String>();
        if (match.group(4) != null) {
            for (String parameter : match.group(4).split(";", -1)) {
                String[] parts = parameter.split("=", 2);
                if (parts.length != 2 || !JDBC_OPTIONS.contains(parts[0])
                        || options.putIfAbsent(parts[0], parts[1]) != null
                        || !(parts[0].endsWith("Timeout") ? parts[1].matches("[0-9]{1,9}")
                        : Set.of("true", "false").contains(parts[1])))
                    throw new IllegalArgumentException(ENDPOINT_UNSUPPORTED);
            }
        }
        return new Address(match.group(1).toLowerCase(Locale.ROOT), port, database,
                options.getOrDefault("encrypt", "false"), "true".equals(options.get("trustServerCertificate")));
    }

    @Override public boolean available() {
        try {
            Class.forName(SqlServerTargetDialect.DRIVER, false, SqlServerRestrictedQueryProvider.class.getClassLoader());
            return true;
        } catch (ClassNotFoundException | LinkageError unavailable) {
            return false;
        }
    }

    @Override public Connection open(Endpoint endpoint) throws SQLException {
        throw new SQLException("CONNECTION_QUERY_PROFILE_TRANSPORT_UNAVAILABLE");
    }

    @Override public Connection open(Endpoint endpoint, Transport transport) throws SQLException {
        String url = "jdbc:sqlserver://" + endpoint.host() + ":" + endpoint.port() + ";databaseName=" + endpoint.database();
        boolean trustStore = transport.trustStorePath() != null;
        var options = new HashMap<>(Map.ofEntries(
                Map.entry("encrypt", trustStore ? "true" : endpoint.sslMode()),
                Map.entry("trustServerCertificate", Boolean.toString(!trustStore && transport.trustServerCertificate())),
                Map.entry("sendStringParametersAsUnicode", "true"),
                Map.entry("loginTimeout", "3"),
                Map.entry("socketTimeout", "4000"),
                Map.entry("cancelQueryTimeout", "2"),
                Map.entry("applicationName", endpoint.application())));
        if (trustStore) {
            options.put("trustStore", transport.trustStorePath());
            options.put("trustStoreType", "PKCS12");
            options.put("trustStorePassword", transport.trustStorePassword());
        }
        return transport.jdbc().open(SqlServerTargetDialect.DRIVER, url, endpoint.login(), endpoint.credential(), options);
    }

    @Override public String compile(Select select) {
        if (select.predicates().stream().anyMatch(column -> column.type() == Type.TEXT))
            throw new IllegalArgumentException("CONNECTION_QUERY_PREDICATE_LENGTHS_REQUIRED");
        return compile(select, java.util.Collections.nCopies(select.predicates().size(), 0));
    }

    @Override public String compile(Select select, List<Integer> predicateUtf16Bytes) {
        List<String> projections = select.columns().stream().map(selection -> {
            if (selection.redacted()) return "CAST(NULL AS nvarchar(1))";
            String column = "q." + quote(selection.name());
            return switch (selection.type()) {
                case TEXT -> "LEFT(" + column + " COLLATE Latin1_General_100_CI_AS_SC, " + (select.textCodePoints() + 1) + ")";
                case BOOLEAN -> "CASE " + column + " WHEN 1 THEN N'true' WHEN 0 THEN N'false' END";
                case INTEGER, BIGINT -> "CAST(" + column + " AS nvarchar(30))";
            };
        }).toList();
        if (predicateUtf16Bytes.size() != select.predicates().size())
            throw new IllegalArgumentException("CONNECTION_QUERY_PREDICATE_LENGTHS_INVALID");
        List<String> predicates = new ArrayList<>();
        for (int index = 0; index < select.predicates().size(); index++) {
            var selection = select.predicates().get(index);
            String column = "q." + quote(selection.name());
            if (selection.type() == Type.TEXT) {
                int bytes = predicateUtf16Bytes.get(index);
                predicates.add("CONVERT(varbinary(max), " + column + ") = CONVERT(varbinary(max), CAST(? AS nvarchar(256)))"
                        + " AND DATALENGTH(" + column + ") = " + bytes);
            } else predicates.add(column + " = ?");
        }
        String where = predicates.isEmpty() ? "" : " WHERE " + String.join(" AND ", predicates);
        return "SELECT TOP (?) " + String.join(", ", projections) + " FROM " + qualified(select) + " AS q" + where;
    }

    @Override public boolean rowLimitFirst() { return true; }

    private static String qualified(Select select) { return quote(select.schema()) + "." + quote(select.table()); }
    private static String quote(String identifier) { return "[" + identifier + "]"; }

    @Override public boolean secure(Connection connection, StatementUse attempt, String database, String login, Select query)
            throws SQLException {
        return secureSelect(connection, attempt, database, login, query, false);
    }

    @Override public boolean secureSavedConnection(Connection connection, StatementUse attempt, String database,
                                                   String login, Select query, Set<TableScope> allowedTables) throws SQLException {
        return secureSelect(connection, attempt, database, login, query, true);
    }

    private static void verifySavedAccess(Connection connection, StatementUse attempt, String database,
                                          String login, Select query) throws SQLException {
        try (var statement = connection.prepareStatement("""
                SELECT DB_NAME(),ORIGINAL_LOGIN(),SUSER_SNAME(),CONVERT(int,SERVERPROPERTY('ProductMajorVersion')),
                       HAS_PERMS_BY_NAME(?, 'OBJECT', 'SELECT')
                """)) {
            statement.setNString(1, qualified(query));
            attempt.use(statement);
            try (var rows = statement.executeQuery()) {
                if (!rows.next() || !database.equals(rows.getString(1)) || !login.equals(rows.getString(2))
                        || !login.equals(rows.getString(3)) || rows.getInt(4) != 17 || rows.getInt(5) != 1) throw rejected();
            }
        }
    }

    private static boolean secureSelect(Connection connection, StatementUse attempt, String database, String login,
                                        Select query, boolean saved) throws SQLException {
        try {
            connection.setNetworkTimeout(Runnable::run, 4000);
            connection.setAutoCommit(false);
            execute(connection, attempt, "SET LOCK_TIMEOUT 1000");
            if (saved) {
                verifySavedAccess(connection, attempt, database, login, query);
            } else {
                verifyIdentity(connection, attempt, database, login);
                verifyPrivileges(connection, attempt, query);
            }
            int object = verifyTable(connection, attempt, query);
            // Retain a shared table lock until the bounded result is read and the transaction is rolled back.
            try (var statement = connection.prepareStatement("SELECT TOP (1) 1 FROM " + qualified(query)
                    + " WITH (TABLOCK, HOLDLOCK)")) {
                attempt.use(statement);
                try (var ignored = statement.executeQuery()) { /* Acquires the lock without reading business values. */ }
            }
            if (object != verifyTable(connection, attempt, query)) throw rejected();
            Map<String, Type> columns = new LinkedHashMap<>();
            query.columns().forEach(column -> columns.put(column.name(), column.type()));
            query.predicates().forEach(column -> columns.put(column.name(), column.type()));
            verifyColumns(connection, attempt, object, columns);
            return true;
        } catch (Rejected invalid) {
            return false;
        }
    }

    private static void verifyIdentity(Connection connection, StatementUse attempt, String database, String login) throws SQLException {
        try (var statement = connection.prepareStatement(CHECK_IDENTITY)) {
            attempt.use(statement);
            try (var result = statement.executeQuery()) {
                if (!result.next() || !database.equals(result.getString(1)) || !login.equals(result.getString(2))
                        || !login.equals(result.getString(3)) || !login.equals(result.getString(4)) || result.getInt(5) != 17
                        || result.next()) throw rejected();
            }
        }
    }

    private static void verifyPrivileges(Connection connection, StatementUse attempt, Select table)
            throws SQLException {
        try (var statement = connection.prepareStatement(CHECK_PRIVILEGES)) {
            statement.setNString(1, qualified(table));
            statement.setNString(2, qualified(table));
            attempt.use(statement);
            try (var result = statement.executeQuery()) {
                if (!result.next() || result.getInt(1) != 1 || result.next()) throw rejected();
            }
        }
    }

    private static int verifyTable(Connection connection, StatementUse attempt, Select table) throws SQLException {
        try (var statement = connection.prepareStatement(CHECK_OBJECT)) {
            statement.setNString(1, table.schema());
            statement.setNString(2, table.table());
            attempt.use(statement);
            try (var result = statement.executeQuery()) {
                if (!result.next() || !table.schema().equals(result.getString(2)) || !table.table().equals(result.getString(3)))
                    throw rejected();
                int id = result.getInt(1);
                if (result.next()) throw rejected();
                return id;
            }
        }
    }

    private static void verifyColumns(Connection connection, StatementUse attempt, int object,
                                      Map<String, Type> columns) throws SQLException {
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

    private static int nativeType(Type type) {
        return switch (type) {
            case BOOLEAN -> 104;
            case INTEGER -> 56;
            case BIGINT -> 127;
            case TEXT -> 231;  // nvarchar
        };
    }

    private static void execute(Connection connection, StatementUse attempt, String sql) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            attempt.use(statement);
            statement.execute();
        }
    }

    @Override public Relation relation(Connection connection, String schema, String table, Set<String> allowedColumns) throws SQLException {
        String relationSql = """
                SELECT o.object_id, o.type, CONVERT(nvarchar(1024), p.value)
                FROM sys.objects o JOIN sys.schemas s ON s.schema_id=o.schema_id
                LEFT JOIN sys.extended_properties p ON p.class=1 AND p.major_id=o.object_id
                    AND p.minor_id=0 AND p.name=N'MS_Description'
                WHERE s.name=? AND o.name=? AND o.type IN ('U','V') AND o.is_ms_shipped=0
                    AND HAS_PERMS_BY_NAME(QUOTENAME(s.name)+N'.'+QUOTENAME(o.name),'OBJECT','SELECT')=1
                """;
        int object;
        String kind;
        String comment;
        try (var statement = connection.prepareStatement(relationSql)) {
            statement.setQueryTimeout(3);
            statement.setNString(1, schema);
            statement.setNString(2, table);
            try (var result = statement.executeQuery()) {
                if (!result.next()) throw rejected();
                object = result.getInt(1);
                kind = "V".equals(result.getString(2).trim()) ? "VIEW" : "TABLE";
                comment = result.getString(3);
            }
        }
        var columns = new LinkedHashMap<String, ColumnDetail>();
        try (var statement = connection.prepareStatement("""
                SELECT c.name, TYPE_NAME(c.user_type_id), c.is_nullable, CONVERT(nvarchar(1024), p.value),
                    CASE WHEN c.is_computed=0 AND c.encryption_type IS NULL AND c.user_type_id=c.system_type_id
                         THEN 1 ELSE 0 END
                FROM sys.columns c LEFT JOIN sys.extended_properties p ON p.class=1 AND p.major_id=c.object_id
                    AND p.minor_id=c.column_id AND p.name=N'MS_Description'
                WHERE c.object_id=? AND c.is_hidden=0 ORDER BY c.column_id
                """)) {
            statement.setQueryTimeout(3);
            statement.setInt(1, object);
            try (var result = statement.executeQuery()) {
                while (result.next()) {
                    String column = result.getString(1);
                    if (allowedColumns.contains(column)) columns.put(column, new ColumnDetail(column,
                            result.getString(2), result.getBoolean(3), result.getString(4),
                            "TABLE".equals(kind) && result.getBoolean(5)));
                }
            }
        }
        var indexes = new LinkedHashMap<String, List<String>>();
        var hidden = new java.util.HashSet<String>();
        try (var statement = connection.prepareStatement("""
                SELECT TOP (4096) i.name, c.name
                FROM sys.indexes i JOIN sys.index_columns ic ON ic.object_id=i.object_id AND ic.index_id=i.index_id
                LEFT JOIN sys.columns c ON c.object_id=ic.object_id AND c.column_id=ic.column_id
                WHERE i.object_id=? AND i.name IS NOT NULL AND i.is_hypothetical=0
                ORDER BY i.index_id, ic.index_column_id
                """)) {
            statement.setQueryTimeout(3);
            statement.setInt(1, object);
            try (var result = statement.executeQuery()) {
                while (result.next()) {
                    String index = result.getString(1), column = result.getString(2);
                    if (column == null || !columns.containsKey(column)) hidden.add(index);
                    else if (indexes.size() < 64 || indexes.containsKey(index)) {
                        var fields = indexes.computeIfAbsent(index, ignored -> new ArrayList<>());
                        if (fields.size() < 32) fields.add(column);
                        else hidden.add(index);
                    }
                }
            }
        }
        indexes.keySet().removeAll(hidden);
        return new Relation(kind, comment, List.copyOf(columns.values()), indexes);
    }

    private static final class Rejected extends SQLException {
        Rejected() { super("CONNECTION_QUERY_PROFILE_REJECTED"); }
    }

    private static Rejected rejected() { return new Rejected(); }
}
