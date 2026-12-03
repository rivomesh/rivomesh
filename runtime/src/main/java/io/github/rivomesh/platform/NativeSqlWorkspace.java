package io.github.rivomesh.platform;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.cdc.ClickHouseHttpClient;
import io.github.rivomesh.cdc.HiveSqlClient;
import io.github.rivomesh.cdc.TargetProduct;
import io.github.rivomesh.cdc.NativeSnapshots;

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
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Semaphore;
import java.util.regex.Pattern;

/** Native SQL under an explicitly chosen saved database role. Each execution owns its session. */
final class NativeSqlWorkspace {
    private static final Set<String> PRODUCTS = Set.of("MYSQL", "POLARDB", "MARIADB", "PERCONA_SERVER", "TIDB", "POSTGRESQL", "SQLSERVER", "ORACLE", "OPENGAUSS",
            "GAUSSDB", "KINGBASE", "GBASE_8C", "GBASE_8S", "GBASE_8A", "OCEANBASE", "DM", "DORIS", "CLICKHOUSE", "HIVE", "IBM_DB2", "OSCAR", "SAP_HANA", "STARROCKS", "GREENPLUM", "CLOUDBERRY", "REDIS", "MONGODB", "HBASE", "PARQUET");
    private static final Set<String> PG_DATABASE = Set.of("POSTGRESQL", "OPENGAUSS", "GAUSSDB", "KINGBASE", "GBASE_8C", "GREENPLUM", "CLOUDBERRY");
    private static final Set<String> MYSQL_DATABASE = Set.of("MYSQL", "POLARDB", "MARIADB", "PERCONA_SERVER", "TIDB", "OCEANBASE", "DORIS", "GBASE_8A", "STARROCKS");
    private static final Set<String> GAUSS_SYSTEM_SCHEMAS = Set.of("blockchain", "cstore", "db4ai", "dbe_application_info",
            "dbe_compression", "dbe_describe", "dbe_file", "dbe_heat_map", "dbe_ilm", "dbe_ilm_admin", "dbe_lob",
            "dbe_match", "dbe_output", "dbe_perf", "dbe_pldebugger", "dbe_pldeveloper", "dbe_profiler", "dbe_random", "dbe_raw",
            "dbe_scheduler", "dbe_session", "dbe_sql", "dbe_sql_util", "dbe_stats", "dbe_task", "dbe_utility",
            "dbe_xml", "dbe_xmldom", "dbe_xmlgen", "dbe_xmlparser", "gql_temp", "pkg_service", "pkg_util",
            "prvt_ilm", "snapshot", "sqladvisor", "sys");
    private static final Pattern JDBC_PATH = Pattern.compile("(jdbc:[a-zA-Z0-9]+://[^/?#]+)(?:/[^?#]*)?(\\?[^#]*)?");
    private static final Pattern SQLSERVER_DATABASE = Pattern.compile("(?i)(;databaseName=)(?:\\{(?:[^}]|}})*}|[^;]*)");
    private static final int MAX_SQL_LENGTH = 16384;
    private static final int MAX_SQL_BYTES = MAX_SQL_LENGTH * 4;
    private static final int QUERY_TIMEOUT_SECONDS = 10;
    private static final int DEFAULT_QUERY_LIMIT = 100;
    private static final int MAX_CELL = 16_384;
    private static final int MAX_COLUMN_LABEL = 1024;
    private static final int MAX_RESULTS = 8;
    private static final int MAX_COLUMNS = 64;
    private static final int MAX_DATABASES = 500;
    private static final int MAX_TABLE_TEXT = 120_000;
    private final Semaphore concurrent = new Semaphore(3);

    record DatabasePage(List<String> databases, boolean truncated,
                        @JsonInclude(JsonInclude.Include.NON_NULL) String currentDatabase) {}
    record CellIndex(int row, int column) {}
    record Tabular(List<String> columns, List<List<String>> rows, Integer affectedRows, boolean truncated,
                   List<Integer> detailColumns, List<CellIndex> truncatedCells) {
        Tabular(List<String> columns, List<List<String>> rows, Integer affectedRows, boolean truncated) {
            this(columns, rows, affectedRows, truncated, List.of(), List.of());
        }
    }
    record Execution(List<Tabular> results, long elapsedMillis, boolean moreResults, Integer automaticLimit) {
        Execution(List<Tabular> results, long elapsedMillis, boolean moreResults) {
            this(results, elapsedMillis, moreResults, null);
        }
    }

    static boolean supports(String product) {
        return PRODUCTS.contains(product) || MountedFileWorkspace.supports(product) || NativeSnapshotWorkspace.available(product);
    }

    static boolean listsDatabases(String product) {
        return NativeDataWorkspace.supports(product) || "SAP_HANA".equals(product) || pathDatabase(product) || "OSCAR".equals(product) || "SQLSERVER".equals(product) || "CLICKHOUSE".equals(product);
    }

    private static boolean pathDatabase(String product) {
        return PG_DATABASE.contains(product) || MYSQL_DATABASE.contains(product);
    }

    DatabasePage databases(ConnectionRegistry.Definition definition) {
        String product = definition.product();
        if (MountedFileWorkspace.supports(product)) {
            String dataset = io.github.rivomesh.cdc.SnapshotFiles.require(product).profile().namespace();
            return new DatabasePage(List.of(dataset), false, dataset);
        }
        if (NativeDataWorkspace.supports(product) || "SAP_HANA".equals(product))
            return new DatabasePage(List.of(), false, null);
        acquire();
        try {
            return "CLICKHOUSE".equals(product) ? clickHouseDatabases(definition) : jdbcDatabases(definition);
        } catch (SQLException failure) {
            throw new TaskService.Conflict(code(failure));
        } finally {
            concurrent.release();
        }
    }

    private static DatabasePage jdbcDatabases(ConnectionRegistry.Definition definition) throws SQLException {
        String product = definition.product();
        if ("OSCAR".equals(product)) {
            try (var ignored = OscarCatalog.open(definition)) {
                String name = OscarCatalog.database(definition.endpoint());
                return new DatabasePage(List.of(name), false, name);
            }
        }
        String sql = switch (product) {
            case "MYSQL", "POLARDB", "MARIADB", "PERCONA_SERVER", "TIDB", "OCEANBASE", "DORIS", "STARROCKS" -> "SHOW DATABASES";
            case "GBASE_8A" -> """
                    SELECT SCHEMA_NAME FROM information_schema.SCHEMATA
                    WHERE SCHEMA_NAME NOT IN ('gbase','mysql','information_schema','performance_schema','sys')
                    ORDER BY SCHEMA_NAME
                    """;
            case "POSTGRESQL", "OPENGAUSS", "GAUSSDB", "KINGBASE", "GBASE_8C", "GREENPLUM", "CLOUDBERRY" -> """
                    SELECT datname FROM pg_catalog.pg_database
                    WHERE datallowconn AND (NOT datistemplate OR datname=pg_catalog.current_database())
                      AND pg_catalog.has_database_privilege(oid,'CONNECT')
                    ORDER BY datname
                    """;
            case "SQLSERVER" -> """
                    SELECT name FROM sys.databases WHERE state=0 AND HAS_DBACCESS(name)=1 ORDER BY name
                    """;
            default -> throw new IllegalArgumentException("SQL_WORKSPACE_INVALID");
        };
        try (var connection = open(definition); var statement = connection.createStatement()) {
            String active = currentDatabase(connection, product);
            statement.setQueryTimeout(5);
            try (var rows = statement.executeQuery(sql)) {
                var result = new ArrayList<String>();
                while (rows.next()) {
                    String name = rows.getString(1);
                    if (!selectableDatabase(name) || !visibleObject(product, ConnectionExplorer.Kind.CATALOG, name, null)) continue;
                    if (result.size() == MAX_DATABASES) return databasePage(result, true, active);
                    result.add(name);
                }
                return databasePage(result, false, active);
            }
        }
    }

    private static DatabasePage clickHouseDatabases(ConnectionRegistry.Definition definition) throws SQLException {
        try (var client = clickHouseClient(definition)) {
            var rows = client.query("""
                    SELECT name, currentDatabase() FROM system.databases
                    WHERE lower(name) NOT IN ('system', 'information_schema') ORDER BY name LIMIT
                    """ + (MAX_DATABASES + 1)).path("data");
            var result = new ArrayList<String>();
            String active = null;
            for (JsonNode row : rows) {
                String name = row.get(0).textValue();
                if (selectableDatabase(name)) result.add(name);
                if (active == null) active = row.get(1).textValue();
            }
            return databasePage(result.subList(0, Math.min(result.size(), MAX_DATABASES)), rows.size() > MAX_DATABASES, active);
        } catch (SyncFailure failure) {
            throw clickHouseFailure(failure);
        } catch (Exception failure) {
            throw new SQLException("CLICKHOUSE_CONNECTION_FAILED", "08006", failure);
        }
    }

    private static DatabasePage databasePage(List<String> result, boolean truncated, String active) {
        return new DatabasePage(List.copyOf(result), truncated, active != null && result.contains(active) ? active : null);
    }

    private static boolean selectableDatabase(String name) {
        return name != null && !name.isBlank() && name.length() <= 128
                && name.codePoints().noneMatch(Character::isISOControl);
    }

    private static String currentDatabase(Connection connection, String product) throws SQLException {
        String sql = PG_DATABASE.contains(product) ? "SELECT pg_catalog.current_database()"
                : "SQLSERVER".equals(product) ? "SELECT DB_NAME()"
                : "GBASE_8S".equals(product) ? "SELECT TRIM(DBINFO('dbname')) FROM systables WHERE tabid=1" : null;
        if (sql == null && "STARROCKS".equals(product)) sql = "SELECT DATABASE()";
        if (sql == null) return connection.getCatalog();
        try (var statement = connection.createStatement()) {
            statement.setQueryTimeout(5);
            try (var row = statement.executeQuery(sql)) {
                return row.next() ? row.getString(1) : null;
            }
        }
    }

    // This is an object browser filter. Native SQL continues to use the selected database account.
    static boolean visibleObject(String product, ConnectionExplorer.Kind kind, String name, String type) {
        String identifier = name.toLowerCase(Locale.ROOT);
        return switch (kind) {
            case CATALOG -> switch (product) {
                case "MYSQL", "POLARDB", "MARIADB", "PERCONA_SERVER", "TIDB", "OCEANBASE", "GBASE_8A" -> !Set.of("information_schema", "performance_schema", "mysql", "sys").contains(identifier);
                case "SQLSERVER" -> !Set.of("master", "model", "msdb", "tempdb", "mssqlsystemresource").contains(identifier);
                case "POSTGRESQL", "KINGBASE", "GBASE_8C", "GREENPLUM", "CLOUDBERRY" -> !Set.of("template0", "template1").contains(identifier);
                case "OPENGAUSS", "GAUSSDB" -> !Set.of("template0", "template1", "templatea", "templatem").contains(identifier);
                case "CLICKHOUSE" -> !Set.of("system", "information_schema").contains(identifier);
                case "DORIS", "STARROCKS" -> !Set.of("information_schema", "mysql", "__internal_schema").contains(identifier);
                default -> true;
            };
            case SCHEMA -> switch (product) {
                case "POSTGRESQL", "OPENGAUSS", "GAUSSDB", "KINGBASE", "GBASE_8C", "GREENPLUM", "CLOUDBERRY" ->
                        !Set.of("pg_catalog", "pg_toast", "information_schema").contains(identifier)
                                && !identifier.startsWith("pg_temp_") && !identifier.startsWith("pg_toast_temp_")
                                && (!Set.of("OPENGAUSS", "GAUSSDB").contains(product) || !GAUSS_SYSTEM_SCHEMAS.contains(identifier));
                case "SQLSERVER" -> !Set.of("sys", "information_schema").contains(identifier);
                case "ORACLE" -> !Set.of("sys", "system", "xdb", "mdsys", "ctxsys", "ordsys", "orddata", "ordplugins",
                        "wmsys", "dbsnmp", "audsys", "outln", "gsmadmin_internal", "dvsys", "dvf", "lbacsys",
                        "olapsys", "sysman", "ojvmsys", "appqossys", "apex_public_user", "flows_files", "ggsys",
                        "sysbackup", "sysdg", "syskm", "sysrac", "c##cloud$service").contains(identifier)
                        && !identifier.matches("apex_[0-9]{6}");
                case "DM" -> !Set.of("sys", "sysauditor", "syssso", "sysjob", "dminfo").contains(identifier);
                case "IBM_DB2" -> !identifier.startsWith("sys") && !Set.of("nullid", "sqlj").contains(identifier);
                default -> true;
            };
            case TABLE -> (type == null || !type.toUpperCase(Locale.ROOT).startsWith("SYSTEM "))
                    && (!"CLICKHOUSE".equals(product) || !identifier.startsWith(".inner."));
            default -> true;
        };
    }

    static ConnectionExplorer.Page visibleCatalog(String product, ConnectionExplorer.Page page) {
        var items = page.items().stream().filter(item -> visibleObject(product, page.kind(), item.name(), item.type())).toList();
        return new ConnectionExplorer.Page(page.revision(), page.nodeId(), page.observedAt(), page.kind(),
                items, page.next(), page.relation());
    }

    Execution execute(ConnectionRegistry.Definition definition, String selectedDatabase, String sql, int rowLimit)
            throws SQLException, IOException {
        if (sql == null || sql.isBlank() || sql.length() > MAX_SQL_LENGTH || sql.indexOf(0) >= 0
                || rowLimit < 1 || rowLimit > 200) throw new IllegalArgumentException("SQL_WORKSPACE_INVALID");
        if (NativeSnapshots.supports(definition.product())) NativeSnapshots.require(definition.product());
        var scoped = database(definition, selectedDatabase);
        acquire();
        long began = System.nanoTime();
        try {
            if (NativeDataWorkspace.supports(scoped.product()))
                return new Execution(List.of(NativeDataWorkspace.execute(scoped, sql, rowLimit)), elapsed(began), false);
            String statement = "IBM_DB2".equals(scoped.product()) ? WorkspaceSelectLimit.db2Statement(sql) : sql;
            var prepared = WorkspaceSelectLimit.prepare(statement, scoped.product(), DEFAULT_QUERY_LIMIT);
            Execution execution = switch (scoped.product()) {
                case "CLICKHOUSE" -> new Execution(clickHouse(scoped, selectedDatabase, prepared.sql(), rowLimit),
                        elapsed(began), false);
                case "HIVE" -> new Execution(hive(scoped, selectedDatabase, prepared.sql(), rowLimit),
                        elapsed(began), false);
                default -> jdbc(scoped, selectedDatabase, prepared.sql(), rowLimit, began);
            };
            return new Execution(execution.results(), execution.elapsedMillis(), execution.moreResults(), prepared.automaticLimit());
        } finally {
            concurrent.release();
        }
    }

    private static Execution jdbc(ConnectionRegistry.Definition definition, String selectedDatabase, String sql, int rowLimit, long began)
            throws SQLException, IOException {
        try (var connection = open(definition); var statement = connection.createStatement()) {
            if ("IBM_DB2".equals(definition.product())) {
                Db2Catalog.verify(connection);
                if (selectedDatabase != null && !selectedDatabase.equals(Db2Catalog.currentDatabase(connection)))
                    throw new TaskService.Conflict("CONNECTION_EXPLORER_SCOPE_NOT_VISIBLE");
            } else if (selectedDatabase != null && "OSCAR".equals(definition.product())) {
                if (!selectedDatabase.equals(OscarCatalog.database(definition.endpoint())))
                    throw new TaskService.Conflict("CONNECTION_EXPLORER_SCOPE_NOT_VISIBLE");
            } else if (selectedDatabase != null && "GBASE_8S".equals(definition.product())) {
                if (!selectedDatabase.equals(currentDatabase(connection, definition.product())))
                    throw new TaskService.Conflict("CONNECTION_EXPLORER_SCOPE_NOT_VISIBLE");
            } else if (selectedDatabase != null && listsDatabases(definition.product())
                    && !"SAP_HANA".equals(definition.product()) && !selectedDatabase.equals(currentDatabase(connection, definition.product()))) {
                throw new TaskService.Conflict("CONNECTION_EXPLORER_SCOPE_NOT_VISIBLE");
            }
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
                table = "GBASE_8S".equals(definition.product()) ? statement.getMoreResults()
                        : statement.getMoreResults(Statement.CLOSE_CURRENT_RESULT);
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
        try (var client = clickHouseClient(definition)) {
            JsonNode result = client.runStatement(sql, database);
            return result == null ? List.of() : List.of(read(result, limit));
        } catch (SyncFailure failure) {
            throw clickHouseFailure(failure);
        } catch (SQLException | IllegalArgumentException failure) {
            throw failure;
        } catch (Exception failure) {
            throw new SQLException("CLICKHOUSE_CONNECTION_FAILED", "08006", failure);
        }
    }

    private static ClickHouseHttpClient clickHouseClient(ConnectionRegistry.Definition definition) throws Exception {
        var settings = new ClickHouseHttpClient.Settings();
        settings.url = definition.endpoint();
        settings.username = definition.username().isBlank() ? "default" : definition.username();
        settings.password = definition.credential() == null ? "" : definition.credential();
        settings.requestTimeoutMillis = QUERY_TIMEOUT_SECONDS * 1000;
        settings.maximumRequestBytes = MAX_SQL_BYTES;
        settings.maximumResponseBytes = 2 * 1024 * 1024;
        return new ClickHouseHttpClient(settings);
    }

    private static SQLException clickHouseFailure(SyncFailure failure) {
        if (failure.getCause() instanceof SocketTimeoutException
                || Set.of("CLICKHOUSE_SERVER_159", "CLICKHOUSE_HTTP_408", "CLICKHOUSE_HTTP_504").contains(failure.code))
            return new SQLTimeoutException(failure.code, failure);
        String state = switch (failure.code) {
            case "CLICKHOUSE_CONNECTION_RETRY", "CLICKHOUSE_TLS_REJECTED" -> "08006";
            case "CLICKHOUSE_SERVER_516", "CLICKHOUSE_HTTP_401" -> "28000";
            default -> "42000";
        };
        return new SQLException(failure.code, state, failure);
    }

    private static long elapsed(long began) {
        return (System.nanoTime() - began) / 1_000_000;
    }

    private static Tabular read(JsonNode result, int limit) throws SQLException {
        var metadata = result.path("meta");
        var data = result.path("data");
        int count = Math.min(metadata.size(), MAX_COLUMNS);
        var columns = new ArrayList<String>(count);
        var details = new ArrayList<Integer>();
        for (int index = 0; index < count; index++) {
            String label = metadata.get(index).path("name").textValue();
            if (label == null) throw new SQLException("CLICKHOUSE_RESPONSE_INVALID", "42000");
            columns.add(shorten(label, MAX_COLUMN_LABEL));
            String nativeType = metadata.get(index).path("type").asText().toLowerCase(Locale.ROOT);
            if (nativeType.contains("string") || nativeType.contains("json")) details.add(index);
        }
        var rows = new ResultRows();
        for (int index = 0; index < Math.min(limit, data.size()) && rows.hasCapacity(); index++) {
            var row = new ArrayList<String>(count);
            for (int column = 0; column < count; column++) {
                JsonNode value = data.get(index).get(column);
                row.add(rows.keep(value.isNull() ? null : value.isContainerNode() ? value.toString() : value.asText(), column));
            }
            rows.add(row);
        }
        return rows.result(columns, details, count < metadata.size() || rows.size() < data.size());
    }

    private static String shorten(String value, int length) {
        if (value.length() <= length) return value;
        if (length > 0 && Character.isHighSurrogate(value.charAt(length - 1))) length--;
        return value.substring(0, length) + "…";
    }

    private static final class ResultRows {
        private final List<List<String>> rows = new ArrayList<>();
        private final List<CellIndex> clipped = new ArrayList<>();
        private int remaining = MAX_TABLE_TEXT;

        boolean hasCapacity() { return remaining > 0; }
        int size() { return rows.size(); }
        void add(List<String> row) { rows.add(java.util.Collections.unmodifiableList(row)); }

        String keep(String value, int column) {
            if (value == null) return null;
            int length = Math.min(MAX_CELL, remaining);
            if (value.length() > length) clipped.add(new CellIndex(size(), column));
            String kept = shorten(value, length);
            remaining = Math.max(0, remaining - kept.length());
            return kept;
        }

        Tabular result(List<String> columns, List<Integer> detailColumns, boolean truncated) {
            return new Tabular(List.copyOf(columns), List.copyOf(rows), null, truncated || !clipped.isEmpty(),
                    List.copyOf(detailColumns), List.copyOf(clipped));
        }
    }

    private static Tabular read(ResultSet result, int limit) throws SQLException, IOException {
        var metadata = result.getMetaData();
        int count = Math.min(metadata.getColumnCount(), MAX_COLUMNS);
        var columns = new ArrayList<String>(count);
        var details = new ArrayList<Integer>();
        var types = new int[count];
        for (int index = 1; index <= count; index++) {
            columns.add(shorten(metadata.getColumnLabel(index), MAX_COLUMN_LABEL));
            int type = metadata.getColumnType(index);
            types[index - 1] = type;
            if (textType(type) || "json".equalsIgnoreCase(metadata.getColumnTypeName(index))
                    || "jsonb".equalsIgnoreCase(metadata.getColumnTypeName(index))) details.add(index - 1);
        }
        var rows = new ResultRows();
        while (rows.size() < limit && rows.hasCapacity() && result.next()) {
            var row = new ArrayList<String>(count);
            for (int index = 1; index <= count; index++)
                row.add(rows.keep(cell(result, index, types[index - 1]), index - 1));
            rows.add(row);
        }
        boolean more = (rows.size() == limit || !rows.hasCapacity()) && result.next();
        return rows.result(columns, details, count < metadata.getColumnCount() || more);
    }

    private static boolean textType(int type) {
        return switch (type) {
            case Types.CHAR, Types.VARCHAR, Types.NCHAR, Types.NVARCHAR, Types.CLOB, Types.NCLOB,
                 Types.LONGVARCHAR, Types.LONGNVARCHAR, Types.SQLXML -> true;
            default -> false;
        };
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
        if (MountedFileWorkspace.supports(definition.product())) {
            if (!io.github.rivomesh.cdc.SnapshotFiles.require(definition.product()).profile().namespace().equals(database))
                throw new IllegalArgumentException("SQL_WORKSPACE_DATABASE_UNSUPPORTED");
            return definition;
        }
        if (NativeDataWorkspace.supports(definition.product()) || "SAP_HANA".equals(definition.product()))
            throw new IllegalArgumentException("SQL_WORKSPACE_DATABASE_UNSUPPORTED");
        if (!selectableDatabase(database)) throw new IllegalArgumentException("SQL_WORKSPACE_INVALID");
        String endpoint = definition.endpoint();
        if (pathDatabase(definition.product())) {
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
        if ("IBM_DB2".equals(definition.product())) return Db2Catalog.open(definition);
        if ("OSCAR".equals(definition.product())) return OscarCatalog.open(definition);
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
        var connection = JdbcConnections.open(driver, definition.endpoint(), definition.username(), definition.credential(),
                Map.copyOf(settings));
        try {
            var product = TargetProduct.valueOf(definition.product());
            if (NativeSnapshots.supports(definition.product())) NativeSnapshots.require(definition.product()).prepareJdbc(connection);
            if (io.github.rivomesh.cdc.AnalyticalJdbcProfile.supports(product))
                io.github.rivomesh.cdc.AnalyticalJdbcProfile.verify(connection, product);
            if (product.mysqlVariant()) io.github.rivomesh.cdc.MysqlVariantProfile.verify(connection, product);
            if (product == TargetProduct.GBASE_8A) Gbase8aCatalog.verify(connection);
            if (product == TargetProduct.GBASE_8S) Gbase8sCatalog.verify(connection);
            if (product == TargetProduct.GBASE_8C) io.github.rivomesh.cdc.Gbase8cProfile.observe(connection);
            if (product == TargetProduct.OCEANBASE) io.github.rivomesh.cdc.OceanBaseProfile.check(connection);
            return connection;
        } catch (SQLException | RuntimeException failure) {
            try { connection.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            if (failure instanceof IllegalStateException && "CONNECTION_PROFILE_MISMATCH".equals(failure.getMessage()))
                throw new TaskService.Conflict("CONNECTION_PROFILE_MISMATCH");
            if (failure instanceof IllegalArgumentException && io.github.rivomesh.cdc.OceanBaseProfile.USER_TENANT_REQUIRED.equals(failure.getMessage()))
                throw new TaskService.Conflict(io.github.rivomesh.cdc.OceanBaseProfile.USER_TENANT_REQUIRED);
            throw failure;
        }
    }

    private void acquire() {
        if (!concurrent.tryAcquire()) throw new TaskService.Conflict("SQL_WORKSPACE_BUSY");
    }
}
