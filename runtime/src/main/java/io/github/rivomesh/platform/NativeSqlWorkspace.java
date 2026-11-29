package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.cdc.ClickHouseHttpClient;
import io.github.rivomesh.cdc.HiveSqlClient;
import io.github.rivomesh.cdc.TargetProduct;

import java.io.IOException;
import java.io.Reader;
import java.net.SocketTimeoutException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLTimeoutException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Semaphore;
import java.util.regex.Pattern;

/** Native SQL under an explicitly chosen saved database role. Each execution owns its session. */
final class NativeSqlWorkspace {
    private static final Set<String> PRODUCTS = Set.of("MYSQL", "POSTGRESQL", "SQLSERVER", "ORACLE", "OPENGAUSS",
            "GAUSSDB", "KINGBASE", "GBASE_8C", "GBASE_8S", "GBASE_8A", "OCEANBASE", "DM", "DORIS", "CLICKHOUSE", "HIVE");
    private static final Set<String> PATH_DATABASE = Set.of("POSTGRESQL", "MYSQL", "OCEANBASE", "DORIS");
    private static final Pattern JDBC_PATH = Pattern.compile("(jdbc:[a-zA-Z0-9]+://[^/?#]+)(?:/[^?#]*)?(\\?[^#]*)?");
    private static final Pattern SQLSERVER_DATABASE = Pattern.compile("(?i)(;databaseName=)(?:\\{(?:[^}]|}})*}|[^;]*)");
    private static final int MAX_SQL_LENGTH = 16384;
    private static final int MAX_SQL_BYTES = MAX_SQL_LENGTH * 4;
    private static final int QUERY_TIMEOUT_SECONDS = 10;
    private static final int MAX_CELL = 1024;
    private static final int MAX_RESULTS = 8;
    private static final int MAX_COLUMNS = 64;
    private static final int MAX_DATABASES = 500;
    private static final int MAX_TABLE_TEXT = 120_000;
    private final Semaphore concurrent = new Semaphore(3);

    record DatabasePage(List<String> databases, boolean truncated) {}
    record Tabular(List<String> columns, List<List<String>> rows, Integer affectedRows, boolean truncated) {}
    record Execution(List<Tabular> results, long elapsedMillis, boolean moreResults) {}

    static boolean supports(String product) { return PRODUCTS.contains(product); }

    static boolean listsDatabases(String product) {
        return Set.of("MYSQL", "OCEANBASE", "POSTGRESQL", "SQLSERVER", "DORIS").contains(product);
    }

    DatabasePage databases(ConnectionRegistry.Definition definition) {
        String sql = switch (definition.product()) {
            case "MYSQL", "OCEANBASE", "DORIS" -> "SHOW DATABASES";
            case "POSTGRESQL" -> """
                    SELECT datname FROM pg_catalog.pg_database
                    WHERE datallowconn AND NOT datistemplate AND pg_catalog.has_database_privilege(oid,'CONNECT')
                    ORDER BY datname
                    """;
            case "SQLSERVER" -> """
                    SELECT name FROM sys.databases WHERE state=0 AND HAS_DBACCESS(name)=1 ORDER BY name
                    """;
            default -> throw new IllegalArgumentException("SQL_WORKSPACE_INVALID");
        };
        acquire();
        try (var connection = open(definition); var statement = connection.createStatement()) {
            statement.setQueryTimeout(5);
            try (var rows = statement.executeQuery(sql)) {
                var result = new ArrayList<String>();
                while (result.size() < MAX_DATABASES && rows.next()) result.add(rows.getString(1));
                return new DatabasePage(List.copyOf(result), result.size() == MAX_DATABASES && rows.next());
            }
        } catch (SQLException failure) {
            throw new TaskService.Conflict(code(failure));
        } finally {
            concurrent.release();
        }
    }

    Execution execute(ConnectionRegistry.Definition definition, String selectedDatabase, String sql, int rowLimit)
            throws SQLException, IOException {
        if (sql == null || sql.isBlank() || sql.length() > MAX_SQL_LENGTH || sql.indexOf(0) >= 0
                || rowLimit < 1 || rowLimit > 200) throw new IllegalArgumentException("SQL_WORKSPACE_INVALID");
        var scoped = database(definition, selectedDatabase);
        acquire();
        long began = System.nanoTime();
        try {
            if ("CLICKHOUSE".equals(scoped.product()))
                return new Execution(clickHouse(scoped, selectedDatabase, sql, rowLimit), elapsed(began), false);
            if ("HIVE".equals(scoped.product()))
                return new Execution(hive(scoped, selectedDatabase, sql, rowLimit), elapsed(began), false);
            return jdbc(scoped, sql, rowLimit, began);
        } finally {
            concurrent.release();
        }
    }

    private static Execution jdbc(ConnectionRegistry.Definition definition, String sql, int rowLimit, long began)
            throws SQLException, IOException {
        try (var connection = open(definition); var statement = connection.createStatement()) {
            statement.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
            try {
                statement.setFetchSize(Math.min(rowLimit + 1, 64));
            } catch (SQLFeatureNotSupportedException unsupported) {
                // The HTTP response remains bounded when the driver does not implement fetch sizing.
            }
            // setMaxRows can cap writes on some drivers. Bound only the returned table instead.
            boolean table = statement.execute(sql);
            var results = new ArrayList<Tabular>();
            while (results.size() < MAX_RESULTS) {
                if (table) {
                    try (var rows = statement.getResultSet()) {
                        results.add(read(rows, rowLimit));
                    }
                } else {
                    int count = statement.getUpdateCount();
                    if (count == -1) break;
                    results.add(new Tabular(List.of(), List.of(), count, false));
                }
                table = statement.getMoreResults(Statement.CLOSE_CURRENT_RESULT);
            }
            return new Execution(List.copyOf(results), elapsed(began),
                    results.size() == MAX_RESULTS && (table || statement.getUpdateCount() != -1));
        }
    }

    private static List<Tabular> hive(ConnectionRegistry.Definition definition, String database, String sql, int limit)
            throws SQLException {
        HiveCatalog.database(definition, database);
        try (var client = new HiveSqlClient(definition.endpoint(), definition.username(), definition.credential(),
                QUERY_TIMEOUT_SECONDS, MAX_SQL_BYTES, MAX_TABLE_TEXT * 2)) {
            return client.runStatement(sql, (rows, count) -> {
                if (rows != null) return List.of(read(rows, limit));
                return count < 0 ? List.of() : List.of(new Tabular(List.of(), List.of(), count, false));
            });
        } catch (IllegalArgumentException invalid) {
            throw invalid;
        } catch (Exception failure) {
            Throwable cause = failure instanceof SyncFailure ? failure.getCause() : failure;
            if (cause instanceof SQLException jdbcFailure) {
                for (Throwable nested = jdbcFailure; nested != null; nested = nested.getCause()) {
                    if (nested instanceof SocketTimeoutException) throw new SQLTimeoutException("HIVE_TIMEOUT", failure);
                }
                throw jdbcFailure;
            }
            throw new SQLException(failure instanceof SyncFailure nativeFailure ? nativeFailure.code : "HIVE_SQL_REJECTED",
                    failure instanceof IOException ? "08006" : "42000", failure);
        }
    }

    private static List<Tabular> clickHouse(ConnectionRegistry.Definition definition, String database, String sql, int limit)
            throws SQLException {
        var settings = new ClickHouseHttpClient.Settings();
        settings.url = definition.endpoint();
        settings.username = definition.username().isBlank() ? "default" : definition.username();
        settings.password = definition.credential() == null ? "" : definition.credential();
        settings.requestTimeoutMillis = QUERY_TIMEOUT_SECONDS * 1000;
        settings.maximumRequestBytes = MAX_SQL_BYTES;
        settings.maximumResponseBytes = 2 * 1024 * 1024;
        try (var client = new ClickHouseHttpClient(settings)) {
            JsonNode result = client.runStatement(sql, database);
            return result == null ? List.of() : List.of(read(result, limit));
        } catch (SyncFailure failure) {
            if (failure.getCause() instanceof SocketTimeoutException
                    || Set.of("CLICKHOUSE_SERVER_159", "CLICKHOUSE_HTTP_408", "CLICKHOUSE_HTTP_504").contains(failure.code))
                throw new SQLTimeoutException(failure.code, failure);
            String state = switch (failure.code) {
                case "CLICKHOUSE_CONNECTION_RETRY", "CLICKHOUSE_TLS_REJECTED" -> "08006";
                case "CLICKHOUSE_SERVER_516", "CLICKHOUSE_HTTP_401" -> "28000";
                default -> "42000";
            };
            throw new SQLException(failure.code, state, failure);
        } catch (SQLException | IllegalArgumentException failure) {
            throw failure;
        } catch (Exception failure) {
            throw new SQLException("CLICKHOUSE_CONNECTION_FAILED", "08006", failure);
        }
    }

    private static long elapsed(long began) {
        return (System.nanoTime() - began) / 1_000_000;
    }

    private static Tabular read(JsonNode result, int limit) throws SQLException {
        var metadata = result.path("meta");
        var data = result.path("data");
        int count = Math.min(metadata.size(), MAX_COLUMNS);
        var columns = new ArrayList<String>(count);
        var rows = new ArrayList<List<String>>();
        boolean truncated = count < metadata.size() || data.size() > limit;
        for (int index = 0; index < count; index++) {
            String label = metadata.get(index).path("name").textValue();
            if (label == null) throw new SQLException("CLICKHOUSE_RESPONSE_INVALID", "42000");
            columns.add(shorten(label));
        }
        int characters = 0;
        for (int index = 0; index < Math.min(limit, data.size()); index++) {
            var row = new ArrayList<String>(count);
            for (int column = 0; column < count; column++) {
                JsonNode value = data.get(index).get(column);
                String cell = value.isNull() ? null : value.isContainerNode() ? value.toString() : value.asText();
                if (cell != null) {
                    truncated |= cell.length() > MAX_CELL;
                    cell = shorten(cell);
                    characters += cell.length();
                }
                row.add(cell);
            }
            rows.add(java.util.Collections.unmodifiableList(row));
            if (characters >= MAX_TABLE_TEXT) {
                truncated = true;
                break;
            }
        }
        return new Tabular(List.copyOf(columns), List.copyOf(rows), null, truncated);
    }

    private static String shorten(String value) {
        return value.length() > MAX_CELL ? value.substring(0, MAX_CELL) + "…" : value;
    }

    private static Tabular read(ResultSet result, int limit) throws SQLException, IOException {
        var metadata = result.getMetaData();
        int count = Math.min(metadata.getColumnCount(), MAX_COLUMNS);
        var columns = new ArrayList<String>(count);
        var types = new int[count];
        boolean truncated = count < metadata.getColumnCount();
        for (int index = 1; index <= count; index++) {
            String label = metadata.getColumnLabel(index);
            columns.add(shorten(label));
            types[index - 1] = metadata.getColumnType(index);
        }
        var rows = new ArrayList<List<String>>();
        int characters = 0;
        while (rows.size() < limit && result.next()) {
            var row = new ArrayList<String>(count);
            for (int index = 1; index <= count; index++) {
                String value = cell(result, index, types[index - 1]);
                if (value != null && value.length() > MAX_CELL) {
                    value = value.substring(0, MAX_CELL) + "…";
                    truncated = true;
                }
                if (value != null) characters += value.length();
                row.add(value);
            }
            rows.add(java.util.Collections.unmodifiableList(row));
            if (characters >= MAX_TABLE_TEXT) {
                truncated = true;
                break;
            }
        }
        return new Tabular(List.copyOf(columns), List.copyOf(rows), null,
                truncated || rows.size() == limit && result.next());
    }

    private static String cell(ResultSet result, int index, int type) throws SQLException, IOException {
        return switch (type) {
            case Types.BINARY, Types.VARBINARY, Types.LONGVARBINARY, Types.BLOB -> "[binary]";
            case Types.CLOB, Types.NCLOB, Types.LONGVARCHAR, Types.LONGNVARCHAR -> {
                try (Reader stream = result.getCharacterStream(index)) {
                    if (stream == null) yield null;
                    var buffer = new char[MAX_CELL + 1];
                    int length = 0;
                    while (length < buffer.length) {
                        int read = stream.read(buffer, length, buffer.length - length);
                        if (read <= 0) break;
                        length += read;
                    }
                    yield new String(buffer, 0, length);
                }
            }
            default -> result.getString(index);
        };
    }

    static ConnectionRegistry.Definition database(ConnectionRegistry.Definition definition, String database) {
        if (database == null) return definition;
        if (database.isBlank() || database.length() > 128 || database.codePoints().anyMatch(Character::isISOControl))
            throw new IllegalArgumentException("SQL_WORKSPACE_INVALID");
        String endpoint = definition.endpoint();
        if (PATH_DATABASE.contains(definition.product())) {
            var path = JDBC_PATH.matcher(endpoint);
            if (!path.matches()) throw new IllegalArgumentException("SQL_WORKSPACE_DATABASE_UNSUPPORTED");
            endpoint = path.group(1) + "/" + URLEncoder.encode(database, StandardCharsets.UTF_8).replace("+", "%20")
                    + (path.group(2) == null ? "" : path.group(2));
        } else if ("SQLSERVER".equals(definition.product())) {
            var named = SQLSERVER_DATABASE.matcher(endpoint);
            String property = ";databaseName={" + database.replace("}", "}}") + "}";
            endpoint = named.find() ? named.replaceFirst(java.util.regex.Matcher.quoteReplacement(property)) : endpoint + property;
        } else {
            return definition;
        }
        return new ConnectionRegistry.Definition(definition.id(), definition.revision(), definition.name(),
                definition.product(), endpoint, definition.username(), definition.credential(), definition.createdAt(),
                definition.updatedAt(), definition.lastTest(), definition.roles());
    }

    static String code(SQLException failure) {
        if (failure instanceof JdbcConnections.DriverFailure) return "JDBC_DRIVER_UNAVAILABLE";
        if (failure.getCause() instanceof SyncFailure nativeFailure) {
            switch (nativeFailure.code) {
                case "CLICKHOUSE_RESPONSE_LIMIT": return "SQL_WORKSPACE_RESPONSE_LIMIT";
                case "CLICKHOUSE_WORKSPACE_FORMAT_UNSUPPORTED": return "SQL_WORKSPACE_FORMAT_UNSUPPORTED";
                default: break;
            }
        }
        if (failure instanceof SQLTimeoutException || "57014".equals(failure.getSQLState())) return "SQL_WORKSPACE_TIMEOUT";
        String state = failure.getSQLState();
        if (state != null && (state.startsWith("08") || state.startsWith("28"))) return "SQL_WORKSPACE_CONNECTION_FAILED";
        return "SQL_WORKSPACE_DATABASE_ERROR";
    }

    private static Connection open(ConnectionRegistry.Definition definition) throws SQLException {
        if (!supports(definition.product())) throw new IllegalArgumentException("SQL_WORKSPACE_PRODUCT_UNAVAILABLE");
        String driver = switch (definition.product()) {
            case "DORIS" -> "com.mysql.cj.jdbc.Driver";
            case "GBASE_8A" -> io.github.rivomesh.cdc.Gbase8aMaterializer.DRIVER;
            default -> PipelineConfig.driver(TargetProduct.valueOf(definition.product()));
        };
        var settings = new LinkedHashMap<>(ConnectionExplorer.timeoutProperties(definition.product()));
        if (driver.equals("com.mysql.cj.jdbc.Driver")) {
            settings.putIfAbsent("connectTimeout", "5000");
            settings.putIfAbsent("socketTimeout", "12000");
        }
        return JdbcConnections.open(driver, definition.endpoint(), definition.username(), definition.credential(),
                Map.copyOf(settings));
    }

    private void acquire() {
        if (!concurrent.tryAcquire()) throw new TaskService.Conflict("SQL_WORKSPACE_BUSY");
    }
}
