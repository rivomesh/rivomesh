package io.github.rivomesh;

import io.github.rivomesh.api.RestrictedJdbcQueryProvider;
import java.net.URI;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/** Scopes a MySQL 8.4 reporting login and compiles the validated bounded projection. */
public class MysqlRestrictedQuery implements RestrictedJdbcQueryProvider, RestrictedJdbcQueryProvider.Dialect {
    private static final Pattern GRANT = Pattern.compile(
            "GRANT (.+) ON (\\*\\.\\*|`[a-z_][a-z0-9_]{0,62}`\\.(?:\\*|`[a-z_][a-z0-9_]{0,62}`))"
                    + " TO `([a-z_][a-z0-9_]{0,62})`@`[A-Za-z0-9._:%/-]+`");
    private static final String CHECK_ACCOUNT = """
            SELECT %s, %s,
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

    String serverCheck() { return "@@version_comment LIKE 'MySQL%'"; }
    String versionCheck() { return "@@version LIKE '8.4.%'"; }
    String accountCheck() { return CHECK_ACCOUNT.formatted(versionCheck(),serverCheck()); }
    String timeoutSetting() { return "SET SESSION max_execution_time = 3000"; }
    String generationExpression() { return "GENERATION_EXPRESSION"; }

    @Override public boolean supportsSavedQueries() { return true; }

    @Override public List<String> querySchemas(Connection connection) throws SQLException {
        return List.of(connection.getCatalog());
    }

    @Override public List<QueryTable> queryTables(Connection connection, String schema) throws SQLException {
        return queryTables(connection, schema, null);
    }

    @Override public List<QueryTable> queryTables(Connection connection, String schema, String table) throws SQLException {
        if (!schema.equals(connection.getCatalog())) return List.of();
        var sql = """
                SELECT c.TABLE_NAME,c.COLUMN_NAME,c.DATA_TYPE,c.COLUMN_TYPE,c.CHARACTER_SET_NAME
                FROM information_schema.COLUMNS c JOIN information_schema.TABLES t
                  ON t.TABLE_SCHEMA=c.TABLE_SCHEMA AND t.TABLE_NAME=c.TABLE_NAME
                WHERE c.TABLE_SCHEMA=DATABASE() AND t.TABLE_TYPE='BASE TABLE' AND t.ENGINE='InnoDB'
                  AND %s='' AND FIND_IN_SET('select',c.PRIVILEGES)>0
                """.formatted(generationExpression()) + (table == null ? "" : " AND c.TABLE_NAME=?")
                + " ORDER BY c.TABLE_NAME,c.ORDINAL_POSITION LIMIT 16384";
        var tables = new LinkedHashMap<String,List<Column>>();
        try (var statement = connection.prepareStatement(sql)) {
            statement.setQueryTimeout(RestrictedJdbcQueryProvider.queryTimeoutSeconds());
            if (table != null) statement.setString(1, table);
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    String name = rows.getString(1), column = rows.getString(2);
                    if (!RestrictedJdbcQueryProvider.catalogIdentifier(name) || !RestrictedJdbcQueryProvider.catalogIdentifier(column)) continue;
                    for (var type : Type.values()) {
                        if (!validType(type, rows.getString(3), rows.getString(4), rows.getString(5))) continue;
                        tables.computeIfAbsent(name, ignored -> new ArrayList<>()).add(new Column(column,type,false));
                        break;
                    }
                }
            }
        }
        return tables.entrySet().stream().map(e -> new QueryTable(schema,e.getKey(),List.copyOf(e.getValue()))).toList();
    }

    @Override public boolean queryTimedOut(SQLException failure) {
        return failure.getErrorCode() == 1205 || failure.getErrorCode() == 3024;
    }

    @Override public String product() { return "MYSQL"; }
    @Override public TrustFormat trustFormat() { return TrustFormat.KEYSTORE; }
    @Override public Dialect dialect() { return this; }
    @Override public boolean requireConnectedDatabaseScope() { return true; }
    @Override public boolean databaseIsJdbcCatalog() { return true; }

    @Override public Address address(String endpoint) { return parseAddress(endpoint, false); }
    @Override public Address savedAddress(String endpoint) { return parseAddress(endpoint, true); }

    private static Address parseAddress(String endpoint, boolean savedRead) {
        String incompatible = "CONNECTION_QUERY_PROFILE_ENDPOINT_UNSUPPORTED";
        if (endpoint == null || !endpoint.startsWith("jdbc:mysql://")) throw new IllegalArgumentException(incompatible);
        URI address;
        try {
            address = URI.create(endpoint.substring("jdbc:".length()));
        } catch (IllegalArgumentException failure) {
            throw new IllegalArgumentException(incompatible);
        }
        String host = address.getHost();
        String path = address.getRawPath();
        int port = address.getPort() < 0 ? 3306 : address.getPort();
        String expectedAuthority = host + (address.getPort() < 0 ? "" : ":" + address.getPort());
        if (host == null || !host.matches("[A-Za-z0-9][A-Za-z0-9.-]{0,252}")
                || !expectedAuthority.equals(address.getRawAuthority()) || port < 1 || port > 65535
                || address.getRawFragment() != null
                || path == null || !path.startsWith("/") || !path.substring(1).matches("[a-z_][a-z0-9_]{0,62}")) {
            throw new IllegalArgumentException(incompatible);
        }
        String database = path.substring(1);
        if (List.of("mysql", "sys", "performance_schema", "information_schema").contains(database))
            throw new IllegalArgumentException(incompatible);
        var options = endpointOptions(address.getRawQuery(), savedRead, incompatible);
        String legacy = options.get("useSSL");
        if (legacy != null && options.containsKey("sslMode")) throw new IllegalArgumentException(incompatible);
        String transport = options.getOrDefault("sslMode", "false".equals(legacy) ? "DISABLED" : "PREFERRED");
        if (!Set.of("DISABLED", "PREFERRED", "REQUIRED", "VERIFY_CA", "VERIFY_IDENTITY").contains(transport))
            throw new IllegalArgumentException(incompatible);
        return new Address(host.toLowerCase(Locale.ROOT), port, database, transport, false,
                "true".equals(options.get("allowPublicKeyRetrieval")));
    }

    private static Map<String, String> endpointOptions(String parameters, boolean savedRead, String incompatible) {
        if (parameters == null) return Map.of();
        var result = new HashMap<String, String>();
        for (String parameter : parameters.split("&", -1)) {
            var parts = parameter.split("=", 2);
            if (parts.length != 2 || result.putIfAbsent(parts[0], parts[1]) != null)
                throw new IllegalArgumentException(incompatible);
            // Only transport settings are passed to open(). Bounded projections use UTF-8.
            boolean valid = switch (parts[0]) {
                case "sslMode" -> true; // validated by parseAddress
                case "connectTimeout", "socketTimeout" -> parts[1].matches("[0-9]{1,9}");
                case "useSSL", "allowPublicKeyRetrieval" -> Set.of("true","false").contains(parts[1]);
                case "characterEncoding" -> savedRead && parts[1].matches("(?i)utf-?8");
                case "useUnicode", "rewriteBatchedStatements", "useServerPrepStmts" ->
                        savedRead && Set.of("true","false").contains(parts[1]);
                case "serverTimezone" -> savedRead && java.time.ZoneId.getAvailableZoneIds().contains(parts[1]);
                default -> false;
            };
            if (!valid) throw new IllegalArgumentException(incompatible);
        }
        return result;
    }

    @Override public Connection open(Endpoint endpoint) throws SQLException {
        throw new SQLException("CONNECTION_QUERY_PROFILE_TRANSPORT_REQUIRED");
    }

    @Override public Connection open(Endpoint endpoint, Transport transport) throws SQLException {
        String url = "jdbc:mysql://" + endpoint.host() + ":" + endpoint.port() + "/" + endpoint.database();
        Path trustStore = transport.trustStorePath() == null ? null : Path.of(transport.trustStorePath());
        var options = new HashMap<>(Map.ofEntries(
                Map.entry("sslMode", trustStore == null ? endpoint.sslMode() : "VERIFY_IDENTITY"),
                Map.entry("allowPublicKeyRetrieval", Boolean.toString(trustStore == null && transport.allowPublicKeyRetrieval())),
                Map.entry("allowMultiQueries", "false"),
                Map.entry("useServerPrepStmts", "true"),
                Map.entry("characterEncoding", "UTF-8"),
                Map.entry("connectTimeout", "3000"),
                Map.entry("socketTimeout", "4000")));
        if (trustStore != null) {
            options.put("trustCertificateKeyStoreUrl", trustStore.toUri().toString());
            options.put("trustCertificateKeyStoreType", "PKCS12");
            options.put("trustCertificateKeyStorePassword", transport.trustStorePassword());
            options.put("fallbackToSystemTrustStore", "false");
        }
        return transport.jdbc().open("com.mysql.cj.jdbc.Driver", url, endpoint.login(), endpoint.credential(), Map.copyOf(options));
    }

    @Override public String compile(Select query) {
        List<String> projections = query.columns().stream().map(selection -> {
            if (selection.redacted()) return "NULL";
            String column = "q." + quote(selection.name());
            if (selection.type() == Type.BOOLEAN) {
                return "CASE CAST(" + column + " AS UNSIGNED) WHEN 1 THEN 'true' WHEN 0 THEN 'false' END";
            }
            if (selection.type() == Type.TEXT) {
                return "LEFT(" + column + ", " + (query.textCodePoints() + 1) + ")";
            }
            return "CAST(" + column + " AS CHAR CHARACTER SET utf8mb4)";
        }).toList();
        List<String> predicates = query.predicates().stream().map(selection -> {
            String column = "q." + quote(selection.name());
            if (selection.type() == Type.TEXT) {
                return "CAST(" + column + " AS BINARY) = CAST(? AS BINARY)";
            }
            return column + " = ?";
        }).toList();
        String where = predicates.isEmpty() ? "" : " WHERE " + String.join(" AND ", predicates);
        return "SELECT " + String.join(", ", projections) + " FROM " + qualified(query.schema(), query.table()) + " AS q"
                + where + " LIMIT ?";
    }

    @Override public boolean secure(Connection connection, StatementUse attempt, String database, String login,
                                    Select query) throws SQLException {
        return secure(connection, attempt, database, login, query, Set.of(new TableScope(query.schema(), query.table())));
    }

    @Override public boolean secure(Connection connection, StatementUse attempt, String database, String login,
                                    Select query, Set<TableScope> allowedTables) throws SQLException {
        try {
            verify(connection, attempt, database, login, query, allowedTables);
            return true;
        } catch (Rejected rejected) {
            return false;
        }
    }

    @Override public boolean secureSavedConnection(Connection connection, StatementUse attempt, String database,
                                                    String login, Select query, Set<TableScope> allowedTables) throws SQLException {
        if (!database.equals(query.schema())) return false;
        try {
            verify(connection, attempt, database, login, query, null);
            return true;
        } catch (Rejected rejected) {
            return false;
        }
    }

    private void verify(Connection connection, StatementUse attempt, String database, String login,
                               Select query, Set<TableScope> allowedTables) throws SQLException {
        var relation = new TableScope(query.schema(), query.table());
        connection.setNetworkTimeout(Runnable::run, 4000);
        connection.setAutoCommit(false);
        beginRead(connection, attempt);
        execute(connection, attempt, "SET SESSION lock_wait_timeout = 1");
        execute(connection, attempt, timeoutSetting());
        verifyAccount(connection, attempt, database, login);
        // Independent profiles require a dedicated reporting login. Saved logins use the
        // connected database only, with the same read-only session and locked table checks.
        if (allowedTables != null) verifyGrants(connection, attempt, database, login, allowedTables);
        verifyTable(connection, attempt, relation);
        String table = qualified(relation.schema(), relation.table());
        if (allowedTables == null) {
            // Hold the metadata lock until rollback without requiring LOCK TABLES on saved logins.
            execute(connection, attempt, "SELECT 1 FROM " + table + " AS q LIMIT 0");
        } else {
            protectRead(connection, attempt, table);
        }
        // Read the catalog and projection under the same lock or read-only snapshot.
        verifyTable(connection, attempt, relation);
        try (var statement = connection.prepareStatement(CHECK_COLUMN.replace("GENERATION_EXPRESSION",generationExpression()))) {
            bindTable(statement, relation);
            Map<String, Type> types = new HashMap<>();
            query.columns().forEach(column -> types.put(column.name(), column.type()));
            query.predicates().forEach(column -> types.put(column.name(), column.type()));
            for (var column : types.entrySet()) {
                statement.setString(3, column.getKey());
                attempt.use(statement);
                try (var result = statement.executeQuery()) {
                    if (!result.next() || !relation.schema().equals(result.getString(1))
                            || !relation.table().equals(result.getString(2)) || !column.getKey().equals(result.getString(3))
                            || !validType(column.getValue(), result.getString(4), result.getString(5), result.getString(6))
                            || !"".equals(result.getString(7)) || result.next()) {
                        throw rejected();
                    }
                }
            }
        }
    }

    private void verifyAccount(Connection connection, StatementUse attempt, String database, String login) throws SQLException {
        try (var statement = connection.prepareStatement(accountCheck())) {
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

    private static void verifyGrants(Connection connection, StatementUse attempt, String database, String login,
                                     Set<TableScope> allowedTables) throws SQLException {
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
                    } else if (allowedTables.stream().anyMatch(table -> qualified(table.schema(), table.table()).equals(object))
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

    private static void verifyTable(Connection connection, StatementUse attempt, TableScope table)
            throws SQLException {
        try (var statement = connection.prepareStatement(CHECK_TABLE)) {
            bindTable(statement, table);
            attempt.use(statement);
            try (var result = statement.executeQuery()) {
                if (!result.next() || !table.schema().equals(result.getString(1)) || !table.table().equals(result.getString(2))
                        || !"BASE TABLE".equals(result.getString(3)) || !"InnoDB".equals(result.getString(4))
                        || result.next()) throw rejected();
            }
        }
    }

    private static boolean validType(Type type, String dataType, String columnType, String characterSet) {
        return switch (type) {
            case BOOLEAN -> "bit(1)".equals(columnType);
            case INTEGER -> "int".equals(dataType) && columnType.matches("int(?:\\([0-9]+\\))?");
            case BIGINT -> "bigint".equals(dataType) && columnType.matches("bigint(?:\\([0-9]+\\))?");
            case TEXT -> "utf8mb4".equals(characterSet)
                    && List.of("char", "varchar", "tinytext", "text", "mediumtext", "longtext").contains(dataType);
        };
    }

    void beginRead(Connection connection, StatementUse attempt) throws SQLException {
        execute(connection, attempt, "SET SESSION TRANSACTION READ ONLY");
    }

    void protectRead(Connection connection, StatementUse attempt, String table) throws SQLException {
        execute(connection, attempt, "LOCK TABLES " + table + " AS q READ");
    }

    static void execute(Connection connection, StatementUse attempt, String sql) throws SQLException {
        try (var statement = connection.prepareStatement(sql)) {
            attempt.use(statement);
            statement.execute();
        }
    }

    private static void bindTable(PreparedStatement statement, TableScope table) throws SQLException {
        statement.setString(1, table.schema());
        statement.setString(2, table.table());
    }

    private static String quote(String identifier) { return "`" + identifier + "`"; }

    private static String qualified(String schema, String table) {
        return quote(schema) + "." + quote(table);
    }

    private static Rejected rejected() { return new Rejected(); }

    private static final class Rejected extends SQLException {}
}
