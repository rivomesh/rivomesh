package io.github.rivomesh.platform;

import io.github.rivomesh.cdc.AnalyticalJdbcProfile;

import io.github.rivomesh.cdc.AnalyticalConnectionV1;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.JdbcDatabasePath;
import io.github.rivomesh.api.WorkspaceExtension.Action;
import io.github.rivomesh.api.WorkspaceExtension.Origin;
import io.github.rivomesh.api.NativeSnapshotProvider;
import io.github.rivomesh.cdc.AnalyticalTargets;
import io.github.rivomesh.cdc.CatalogSnapshots;
import io.github.rivomesh.api.AnalyticalCatalog;
import io.github.rivomesh.api.CatalogSnapshotProvider;
import io.github.rivomesh.cdc.TargetProduct;
import io.github.rivomesh.cdc.NativeSnapshots;
import io.github.rivomesh.cdc.NativeSnapshotV1;

import java.io.IOException;
import java.io.Reader;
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

/** Native SQL under an explicitly chosen saved database role. Each execution owns its session. */
final class NativeSqlWorkspace {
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

    static final class Cancellation {
        private java.sql.Statement statement;
        private boolean requested;

        synchronized void attach(java.sql.Statement running) throws SQLException {
            check();
            statement=running;
        }

        synchronized void check() throws SQLException {
            if (requested) throw new SQLException("SQL_WORKSPACE_CANCELLED","57014");
        }

        synchronized boolean requested() {
            return requested;
        }

        synchronized void request() throws SQLException {
            if (requested) return;
            if (statement!=null) statement.cancel();
            requested=true;
        }
    }

    static boolean supportsCancellation(String product) {
        return supports(product) && !NativeDataWorkspace.supports(product)
                && !CatalogSnapshots.httpWorkspaceProfile(product)
                && !AnalyticalConnectionV1.uses(product,AnalyticalConnectionV1.Transport.SESSION);
    }

    static boolean statementCancelled(String product, SQLException failure) {
        if ("57014".equals(failure.getSQLState())) return true;
        var provider = JdbcWorkspaces.find(product);
        if (provider != null && provider.statementCancelled(failure)) return true;
        var review = JdbcConnectionReviews.workspace(product);
        return review != null && review.workspaceStatementCancelled(failure);
    }

    record DatabasePage(List<String> databases, boolean truncated,
                        @JsonInclude(JsonInclude.Include.NON_NULL) String currentDatabase) {}
    record CellIndex(int row, int column) {}
    record Tabular(List<String> columns, List<List<String>> rows, Integer affectedRows, boolean truncated,
                   List<Integer> detailColumns, List<CellIndex> truncatedCells,
                   @JsonInclude(JsonInclude.Include.NON_NULL) Origin origin,
                   @JsonInclude(JsonInclude.Include.NON_NULL) WorkspaceResultReferences.Ticket references,
                   @JsonInclude(JsonInclude.Include.NON_DEFAULT) boolean moreRows) {
        boolean incomplete() {
            return WorkspaceResultReferences.incomplete(truncated, moreRows, !truncatedCells.isEmpty());
        }
        Tabular(List<String> columns, List<List<String>> rows, Integer affectedRows, boolean truncated,
                List<Integer> detailColumns, List<CellIndex> truncatedCells) {
            this(columns, rows, affectedRows, truncated, detailColumns, truncatedCells, null, null, false);
        }
        Tabular describe(Origin source, WorkspaceResultReferences.Ticket ticket) {
            return new Tabular(columns,rows,affectedRows,truncated,detailColumns,truncatedCells,source,ticket,moreRows);
        }
        Tabular(List<String> columns, List<List<String>> rows, Integer affectedRows, boolean truncated) {
            this(columns, rows, affectedRows, truncated, List.of(), List.of());
        }
    }
    // Physical storage identity is only for server-side preview and commit checks.
    static Origin visibleOrigin(Origin origin) {
        if (origin == null || origin.identity() == null) return origin;
        return new Origin(origin.database(), origin.schema(), origin.table(), origin.columns(), origin.denial());
    }

    record Execution(List<Tabular> results, long elapsedMillis, boolean moreResults, Integer automaticLimit,
                     @JsonInclude(JsonInclude.Include.NON_EMPTY) List<WorkspaceExtensions.Decision> editActions) {
        Execution(List<Tabular> results, long elapsedMillis, boolean moreResults, Integer automaticLimit) {
            this(results, elapsedMillis, moreResults, automaticLimit, List.of());
        }

        String editDatabase(String selected) {
            if (selected != null && !selected.isBlank()) return selected;
            if (moreResults || results.size() != 1) return null;
            var origin = results.getFirst().origin();
            return origin == null || origin.denial() != null ? null : origin.database();
        }

        // Describes verified rows only. Product support and actor grants are checked separately.
        Set<Action> verifiedActions() {
            if (moreResults || results.size() != 1) return Set.of();
            var table = results.getFirst();
            if (table.references() == null || table.origin() == null) return Set.of();
            if (table.rows().isEmpty()) return Set.of(Action.INSERT);
            return table.origin().columns().stream().anyMatch(column -> column.writable())
                    ? Set.of(Action.INSERT, Action.UPDATE, Action.DELETE)
                    : Set.of(Action.INSERT, Action.DELETE);
        }

        Execution publicResult(List<WorkspaceExtensions.Decision> actions) {
            var visible = results.stream().map(table -> table.origin() == null ? table :
                    table.describe(visibleOrigin(table.origin()), table.references())).toList();
            return new Execution(visible, elapsedMillis, moreResults, automaticLimit, actions);
        }

        Execution(List<Tabular> results, long elapsedMillis, boolean moreResults) {
            this(results, elapsedMillis, moreResults, null);
        }
    }

    static boolean supports(String product) {
        return NativeDataWorkspace.supports(product) || RelationalConnections.clusterCatalog(product) || JdbcConnectionReviews.workspace(product) != null || EndpointJdbcCatalog.supports(product) || AnalyticalConnectionV1.known(product) || JdbcWorkspaces.supports(product) || CatalogSnapshots.httpWorkspaceProfile(product) || MountedFileWorkspace.supports(product) || NativeSnapshotWorkspace.available(product);
    }

    static boolean listsDatabases(String product) {
        return NativeDataWorkspace.supports(product) || JdbcWorkspaces.boundCatalog(product) || pathDatabase(product) || EndpointJdbcCatalog.supports(product) || databaseSelection(product) != null || CatalogSnapshots.httpWorkspaceProfile(product);
    }

    private static boolean pathDatabase(String product) {
        return (JdbcWorkspaces.profile(product) != null && !JdbcWorkspaces.boundCatalog(product))
                || pgDatabase(product) || JdbcConnectionReviews.workspace(product) != null
                || AnalyticalConnectionV1.uses(product, AnalyticalConnectionV1.Transport.JDBC);
    }

    private static boolean pgDatabase(String product) {
        return RelationalConnections.clusterCatalog(product) || AnalyticalConnectionV1.uses(product, AnalyticalConnectionV1.Transport.PG_MPP);
    }

    private final ManagedFiles managedFiles;

    NativeSqlWorkspace() { this(null); }

    NativeSqlWorkspace(ManagedFiles managedFiles) { this.managedFiles = managedFiles; }

    DatabasePage databases(ConnectionRegistry.Definition definition) {
        requireManagedSqlPath(definition);
        String product = definition.product();
        if (MountedFileWorkspace.supports(product)) {
            String dataset = io.github.rivomesh.cdc.SnapshotFiles.require(product).profile().namespace();
            return new DatabasePage(List.of(dataset), false, dataset);
        }
        if (NativeDataWorkspace.supports(product) || JdbcWorkspaces.boundCatalog(product))
            return new DatabasePage(List.of(), false, null);
        acquire();
        try {
            return CatalogSnapshots.httpWorkspaceProfile(product) ? analyticalDatabases(definition) : jdbcDatabases(definition);
        } catch (SQLException failure) {
            throw new TaskService.Conflict(code(failure));
        } finally {
            concurrent.release();
        }
    }

    private DatabasePage jdbcDatabases(ConnectionRegistry.Definition definition) throws SQLException {
        String product = definition.product();
        if (EndpointJdbcCatalog.supports(product)) {
            try (var ignored = EndpointJdbcCatalog.open(definition)) {
                String name = EndpointJdbcCatalog.database(definition.product(), definition.endpoint());
                return new DatabasePage(List.of(name), false, name);
            }
        }
        var review = JdbcConnectionReviews.workspace(product);
        String sql = JdbcWorkspaces.supports(product) ? JdbcWorkspaces.require(product).databaseListSql()
                : AnalyticalConnectionV1.known(product) ? AnalyticalJdbcProfile.require(product).databaseListSql()
                : review != null ? review.workspaceDatabasesSql()
                : RelationalConnections.requireCatalog(product).databasesSql();
        try (var connection = open(definition, false); var statement = connection.createStatement()) {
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

    private static DatabasePage analyticalDatabases(ConnectionRegistry.Definition definition) throws SQLException {
        var provider = AnalyticalTargets.operations(definition.product());
        try {
            var rows = provider.workspaceDatabases(ConnectionExplorer.analyticalLogin(definition), analyticalOptions(),
                    MAX_DATABASES + 1).path("data");
            var result = new ArrayList<String>();
            String active = null;
            for (JsonNode row : rows) {
                String name = row.get(0).textValue();
                if (selectableDatabase(name)) result.add(name);
                if (active == null) active = row.get(1).textValue();
            }
            return databasePage(result.subList(0, Math.min(result.size(), MAX_DATABASES)), rows.size() > MAX_DATABASES, active);
        } catch (Exception failure) {
            throw provider.workspaceFailure(failure);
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
        String sql = JdbcWorkspaces.supports(product) ? JdbcWorkspaces.require(product).currentDatabaseSql()
                : pgDatabase(product) ? "SELECT pg_catalog.current_database()" : null;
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
        if (JdbcWorkspaces.supports(product)) {
            var provider = JdbcWorkspaces.require(product);
            if (kind == ConnectionExplorer.Kind.CATALOG) return provider.visibleCatalog(identifier);
            if (kind == ConnectionExplorer.Kind.SCHEMA) return provider.visibleSchema(identifier);
        }
        if (CatalogSnapshots.httpWorkspaceProfile(product)) {
            var provider = CatalogSnapshots.find(product);
            if (provider != null && kind == ConnectionExplorer.Kind.CATALOG)
                return provider.visibleObject(AnalyticalCatalog.Kind.CATALOG, identifier);
            if (provider != null && kind == ConnectionExplorer.Kind.TABLE
                    && !provider.visibleObject(AnalyticalCatalog.Kind.TABLE, identifier)) return false;
        }
        if (AnalyticalConnectionV1.uses(product, AnalyticalConnectionV1.Transport.PG_MPP)) {
            if (kind == ConnectionExplorer.Kind.CATALOG) return !Set.of("template0", "template1").contains(identifier);
            if (kind == ConnectionExplorer.Kind.SCHEMA)
                return !Set.of("pg_catalog", "pg_toast", "information_schema").contains(identifier)
                        && !identifier.startsWith("pg_temp_") && !identifier.startsWith("pg_toast_temp_");
        }
        var analytical = AnalyticalConnectionV1.find(product);
        if (kind == ConnectionExplorer.Kind.CATALOG && analytical != null
                && analytical.transport() == AnalyticalConnectionV1.Transport.JDBC)
            return !analytical.hiddenCatalogs().contains(identifier);
        var connectionReview = JdbcConnectionReviews.workspace(product);
        if (kind == ConnectionExplorer.Kind.CATALOG && connectionReview != null)
            return connectionReview.visibleWorkspaceDatabase(identifier);
        var productCatalog = RelationalConnections.catalog(product);
        return switch (kind) {
            case CATALOG -> productCatalog == null || !productCatalog.hiddenDatabases().contains(identifier);
            case SCHEMA -> productCatalog == null || !productCatalog.hiddenSchemas().contains(identifier)
                    && !identifier.startsWith("pg_temp_") && !identifier.startsWith("pg_toast_temp_");
            case TABLE -> type == null || !type.toUpperCase(Locale.ROOT).startsWith("SYSTEM ");
            default -> true;
        };
    }

    static ConnectionExplorer.Page visibleCatalog(String product, ConnectionExplorer.Page page) {
        var items = page.items().stream().filter(item -> visibleObject(product, page.kind(), item.name(), item.type())).toList();
        return new ConnectionExplorer.Page(page.revision(), page.nodeId(), page.observedAt(), page.kind(),
                items, page.next(), page.relation());
    }

    // The member route has no SQL fallback, database override or user-supplied role.
    Execution readNative(ConnectionRegistry.Definition definition, String query) throws SQLException {
        if (!ConnectionRegistry.tenantNativeData(definition.product())) throw new SecurityException("FORBIDDEN");
        if (query==null || query.isBlank() || query.length()>MAX_SQL_LENGTH || query.indexOf(0)>=0)
            throw new IllegalArgumentException("DATA_WORKSPACE_QUERY_INVALID");
        requireManagedSqlPath(definition);
        if (NativeSnapshots.supports(definition.product())) NativeSnapshots.require(definition.product());
        acquire();
        long began=System.nanoTime();
        try {
            return new Execution(List.of(NativeDataWorkspace.execute(definition,query,100)),elapsed(began),false);
        } finally {
            concurrent.release();
        }
    }

    Execution execute(ConnectionRegistry.Definition definition, String selectedDatabase, String sql, int rowLimit,
                      Cancellation cancellation) throws SQLException, IOException {
        if (sql == null || sql.isBlank() || sql.length() > MAX_SQL_LENGTH || sql.indexOf(0) >= 0
                || rowLimit < 1 || rowLimit > 200) throw new IllegalArgumentException("SQL_WORKSPACE_INVALID");
        requireManagedSqlPath(definition);
        if (NativeSnapshots.supports(definition.product())) NativeSnapshots.require(definition.product());
        var scoped = sqlScope(definition, selectedDatabase);
        acquire();
        long began = System.nanoTime();
        try {
            if (NativeDataWorkspace.supports(scoped.product()))
                return new Execution(List.of(NativeDataWorkspace.execute(scoped, sql, rowLimit)), elapsed(began), false);
            var workspace = JdbcWorkspaces.find(scoped.product());
            String statement = workspace == null ? sql : workspace.prepareSql(sql);
            var prepared = WorkspaceSelectLimit.prepare(statement, scoped.product(), DEFAULT_QUERY_LIMIT);
            Execution execution = CatalogSnapshots.httpWorkspaceProfile(scoped.product())
                    ? new Execution(analytical(scoped, selectedDatabase, prepared.sql(), rowLimit), elapsed(began), false)
                    : AnalyticalConnectionV1.uses(scoped.product(), AnalyticalConnectionV1.Transport.SESSION)
                        ? new Execution(nativeSession(scoped, selectedDatabase, prepared.sql(), rowLimit), elapsed(began), false)
                        : jdbc(scoped, selectedDatabase, prepared.sql(), rowLimit, began,cancellation);
            return new Execution(execution.results(), execution.elapsedMillis(), execution.moreResults(), prepared.automaticLimit());
        } finally {
            concurrent.release();
        }
    }

    private Execution jdbc(ConnectionRegistry.Definition definition, String selectedDatabase, String sql, int rowLimit, long began,Cancellation cancellation)
            throws SQLException, IOException {
        try (var connection = open(definition, true); var statement = connection.createStatement()) {
            var workspace = JdbcWorkspaces.find(definition.product());
            if (workspace != null && workspace.boundRead() != null && workspace.boundRead().autoCommit()) {
                JdbcWorkspaces.inspect(definition.product(), connection);
                if (selectedDatabase != null && !selectedDatabase.equals(workspace.readCurrentCatalog(connection)))
                    throw new TaskService.Conflict("CONNECTION_EXPLORER_SCOPE_NOT_VISIBLE");
            } else if (selectedDatabase != null && EndpointJdbcCatalog.supports(definition.product())) {
                if (!selectedDatabase.equals(EndpointJdbcCatalog.database(definition.product(), definition.endpoint())))
                    throw new TaskService.Conflict("CONNECTION_EXPLORER_SCOPE_NOT_VISIBLE");
            } else if (selectedDatabase != null && JdbcWorkspaces.nativeBrowse(definition.product())) {
                if (!selectedDatabase.equals(currentDatabase(connection, definition.product())))
                    throw new TaskService.Conflict("CONNECTION_EXPLORER_SCOPE_NOT_VISIBLE");
            } else if (selectedDatabase != null && listsDatabases(definition.product())
                    && !JdbcWorkspaces.boundCatalog(definition.product()) && !selectedDatabase.equals(currentDatabase(connection, definition.product()))) {
                throw new TaskService.Conflict("CONNECTION_EXPLORER_SCOPE_NOT_VISIBLE");
            }
            statement.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
            try {
                statement.setFetchSize(Math.min(rowLimit + 1, 64));
            } catch (SQLFeatureNotSupportedException unsupported) {
                // The HTTP response remains bounded when the driver does not implement fetch sizing.
            }
            // setMaxRows can cap writes on some drivers. Bound only the returned table instead.
            cancellation.attach(statement);
            cancellation.check();
            boolean table = statement.execute(sql);
            var results = new ArrayList<Tabular>();
            while (results.size() < MAX_RESULTS) {
                if (table) {
                    try (var rows = statement.getResultSet()) {
                        var data = read(rows, rowLimit);
                        var provider = WorkspaceExtensions.local().lineage(definition.product());
                        if (provider != null && results.isEmpty()) {
                            Origin origin;
                            try {
                                origin = data.incomplete() ? new Origin(null,null,null,List.of(),"TRUNCATED")
                                        : provider.inspect(connection, rows.getMetaData(), sql);
                            } catch (SQLException | RuntimeException | LinkageError unavailable) {
                                origin = new Origin(null,null,null,List.of(),"UNVERIFIED_RESULT");
                            }
                            data = data.describe(origin,null);
                        }
                        results.add(data);
                    }
                } else {
                    int count = statement.getUpdateCount();
                    if (count == -1) break;
                    results.add(new Tabular(List.of(), List.of(), count, false));
                }
                table = workspace != null && workspace.nextResultWithoutCloseFlag() ? statement.getMoreResults()
                        : statement.getMoreResults(Statement.CLOSE_CURRENT_RESULT);
            }
            return new Execution(List.copyOf(results), elapsed(began),
                    results.size() == MAX_RESULTS && (table || statement.getUpdateCount() != -1));
        }
    }

    private static List<Tabular> nativeSession(ConnectionRegistry.Definition definition, String database, String sql, int limit)
            throws SQLException {
        var catalog = AnalyticalTargets.catalog(definition.product());
        if (catalog == null) throw new IllegalArgumentException("ANALYTICAL_TARGET_PROVIDER_NOT_INSTALLED");
        try {
            catalog.validateWorkspaceScope(definition.nativeLogin(), database);
        } catch (io.github.rivomesh.api.AnalyticalCatalog.Conflict rejected) {
            throw new TaskService.Conflict(rejected.getMessage());
        }
        var provider = AnalyticalTargets.sqlSession(definition.product());
        try (var client = provider.openSql(ConnectionExplorer.analyticalLogin(definition),
                QUERY_TIMEOUT_SECONDS, MAX_SQL_BYTES, MAX_TABLE_TEXT * 2)) {
            return client.runStatement(sql, (rows, count) -> {
                if (rows != null) return List.of(read(rows, limit));
                return count < 0 ? List.of() : List.of(new Tabular(List.of(), List.of(), count, false));
            });
        } catch (IllegalArgumentException invalid) {
            throw invalid;
        } catch (Exception failure) {
            throw provider.statementFailure(failure);
        }
    }

    private static List<Tabular> analytical(ConnectionRegistry.Definition definition, String database, String sql, int limit)
            throws SQLException {
        var provider = AnalyticalTargets.operations(definition.product());
        try {
            JsonNode result = provider.runStatement(
                    ConnectionExplorer.analyticalLogin(definition), analyticalOptions(), sql, database);
            return result == null ? List.of() : List.of(read(result, limit));
        } catch (SQLException | IllegalArgumentException failure) {
            throw failure;
        } catch (Exception failure) {
            throw provider.workspaceFailure(failure);
        }
    }

    private static Map<String, String> analyticalOptions() {
        return Map.of("requestTimeoutMillis", Integer.toString(QUERY_TIMEOUT_SECONDS * 1000),
                "maximumRequestBytes", Integer.toString(MAX_SQL_BYTES), "maximumResponseBytes", Integer.toString(2 * 1024 * 1024));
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
            if (label == null) throw new SQLException("ANALYTICAL_WORKSPACE_RESPONSE_INVALID", "42000");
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
        return rows.result(columns, details, count < metadata.size() || rows.size() < data.size(), false);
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

        Tabular result(List<String> columns, List<Integer> detailColumns, boolean truncated, boolean moreRows) {
            return new Tabular(List.copyOf(columns), List.copyOf(rows), null, truncated || !clipped.isEmpty(),
                    List.copyOf(detailColumns), List.copyOf(clipped), null, null, moreRows);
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
        boolean missingColumns = count < metadata.getColumnCount();
        return rows.result(columns, details, missingColumns || more,
                more && rows.size() == limit && rows.hasCapacity() && !missingColumns);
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

    // A bound JDBC session may assert its current catalog, never rewrite its endpoint.
    // jdbc() compares this assertion to readCurrentCatalog before executing user SQL.
    static ConnectionRegistry.Definition sqlScope(ConnectionRegistry.Definition definition, String selected) {
        if (selected != null && JdbcWorkspaces.boundCatalog(definition.product())) {
            var read = JdbcWorkspaces.boundRead(definition.product());
            if (read != null && read.autoCommit() && selectableDatabase(selected)) return definition;
        }
        return database(definition, selected);
    }

    static ConnectionRegistry.Definition database(ConnectionRegistry.Definition definition, String database) {
        if (database == null) return definition;
        if (MountedFileWorkspace.supports(definition.product())) {
            if (!io.github.rivomesh.cdc.SnapshotFiles.require(definition.product()).profile().namespace().equals(database))
                throw new IllegalArgumentException("SQL_WORKSPACE_DATABASE_UNSUPPORTED");
            return definition;
        }
        if (NativeDataWorkspace.supports(definition.product()) || JdbcWorkspaces.boundCatalog(definition.product()))
            throw new IllegalArgumentException("SQL_WORKSPACE_DATABASE_UNSUPPORTED");
        if (!selectableDatabase(database)) throw new IllegalArgumentException("SQL_WORKSPACE_INVALID");
        var trust = ManagedJdbcTrust.parse(definition.product(), definition.endpoint());
        String endpoint = trust.endpoint();
        if (pathDatabase(definition.product())) {
            endpoint = JdbcDatabasePath.select(endpoint, database);
        } else {
            var selection = databaseSelection(definition.product());
            if (selection == null) return definition;
            endpoint = selection.endpoint(endpoint, database);
        }
        return new ConnectionRegistry.Definition(definition.id(), definition.revision(), definition.name(),
                definition.product(), trust.url(endpoint), definition.username(), definition.credential(), definition.createdAt(),
                definition.updatedAt(), definition.lastTest(), definition.roles());
    }

    private static io.github.rivomesh.api.JdbcWorkspaceProvider.DatabaseSelection databaseSelection(String product) {
        var provider = JdbcWorkspaces.find(product);
        return provider == null ? null : provider.databaseSelection();
    }

    static String code(SQLException failure) {
        if (failure instanceof JdbcConnections.DriverFailure) return "JDBC_DRIVER_UNAVAILABLE";
        if (failure.getMessage() != null && failure.getMessage().startsWith("CONNECTION_MANAGED_CA_"))
            return failure.getMessage();
        if (failure instanceof CatalogSnapshotProvider.WorkspaceFailure workspaceFailure)
            return workspaceFailure.code().name();
        if (failure instanceof SQLTimeoutException || "57014".equals(failure.getSQLState())) return "SQL_WORKSPACE_TIMEOUT";
        String state = failure.getSQLState();
        if (state != null && (state.startsWith("08") || state.startsWith("28"))) return "SQL_WORKSPACE_CONNECTION_FAILED";
        return "SQL_WORKSPACE_DATABASE_ERROR";
    }

    private static void requireManagedSqlPath(ConnectionRegistry.Definition definition) {
        String product = definition.product();
        if (JdbcConnections.hasManagedCaReference(definition.endpoint()) && (NativeDataWorkspace.supports(product)
                || EndpointJdbcCatalog.supports(product) || CatalogSnapshots.httpWorkspaceProfile(product)
                || AnalyticalConnectionV1.uses(product, AnalyticalConnectionV1.Transport.SESSION)))
            throw new TaskService.Conflict("CONNECTION_MANAGED_CA_PATH_UNSUPPORTED");
    }

    private Connection open(ConnectionRegistry.Definition definition, boolean execution) throws SQLException {
        if (!supports(definition.product())) throw new IllegalArgumentException("SQL_WORKSPACE_PRODUCT_UNAVAILABLE");
        if (EndpointJdbcCatalog.supports(definition.product())) return EndpointJdbcCatalog.open(definition);
        var nativeProvider = NativeSnapshots.find(definition.product());
        var workspace = JdbcWorkspaces.supports(definition.product()) ? JdbcWorkspaces.require(definition.product()) : null;
        var analytical = AnalyticalConnectionV1.find(definition.product());
        String driver = nativeProvider != null ? workspaceDriver(nativeProvider)
                : workspace != null ? workspace.driver()
                : analytical != null && analytical.driver() != null ? analytical.driver()
                : PipelineConfig.driver(TargetProduct.fromName(definition.product()), definition.product());
        var settings = new LinkedHashMap<>(ConnectionExplorer.timeoutProperties(definition.product()));
        if (execution && workspace != null) settings.putAll(workspace.executionProperties(QUERY_TIMEOUT_SECONDS));
        var review = JdbcConnectionReviews.workspace(definition.product());
        var driverDefaults = JdbcConnectionReviews.forWorkspaceDriver(driver);
        if (driverDefaults != null) driverDefaults.workspaceConnectionDefaults().forEach(settings::putIfAbsent);
        if (review != null) review.requireWorkspace(definition.product());
        var connection = ManagedJdbcTrust.open(managedFiles, definition.product(), driver,
                definition.endpoint(), definition.username(), definition.credential(), Map.copyOf(settings));
        try {
            if (nativeProvider != null) {
                nativeProvider.prepareJdbc(connection);
                return connection;
            }
            if (io.github.rivomesh.cdc.CatalogSnapshots.hasCatalogProfile(definition.product())) {
                io.github.rivomesh.cdc.CatalogSnapshots.require(definition.product()).inspectSource(connection);
                return connection;
            }
            if (analytical != null && analytical.driver() != null) {
                AnalyticalJdbcProfile.require(definition.product()).verify(connection);
                return connection;
            }
            var product = workspace == null ? TargetProduct.fromName(definition.product())
                    : java.util.Arrays.stream(TargetProduct.values())
                            .filter(candidate -> candidate.name().equals(definition.product())).findFirst().orElse(null);
            if (workspace != null && JdbcWorkspaces.boundCatalog(definition.product())) workspace.inspect(connection);
            if (product == null) return connection;
            if (io.github.rivomesh.cdc.AnalyticalJdbcProfile.supports(product))
                io.github.rivomesh.cdc.AnalyticalJdbcProfile.verify(connection, definition.product());
            if (workspace != null && workspace.validateSqlConnection()) JdbcWorkspaces.inspect(definition.product(), connection);
            if (workspace != null && workspace.fixedRoleProbe()) workspace.inspect(connection);
            if (review != null) review.openWorkspace(connection, definition.product());
            return connection;
        } catch (SQLException | RuntimeException failure) {
            try { connection.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            if (failure instanceof IllegalStateException && "CONNECTION_PROFILE_MISMATCH".equals(failure.getMessage()))
                throw new TaskService.Conflict("CONNECTION_PROFILE_MISMATCH");
            if (review != null && failure instanceof RuntimeException runtime) {
                String mismatch = review.workspaceMismatch(definition.product(), runtime);
                if (mismatch != null) throw new TaskService.Conflict(mismatch);
            }
            throw failure;
        }
    }

    private static String workspaceDriver(NativeSnapshotProvider provider) {
        if (provider.profile().workspace() != NativeSnapshotProvider.Workspace.JDBC)
            throw new IllegalArgumentException("SQL_WORKSPACE_PRODUCT_UNAVAILABLE");
        var legacy = NativeSnapshotV1.product(provider.profile().product());
        String driver = provider.jdbcWorkspaceDriver();
        if (driver == null && legacy != null) driver = legacy.jdbcWorkspaceDriver();
        if (driver == null) throw new IllegalArgumentException("SQL_WORKSPACE_PRODUCT_UNAVAILABLE");
        return driver;
    }

    private void acquire() {
        if (!concurrent.tryAcquire()) throw new TaskService.Conflict("SQL_WORKSPACE_BUSY");
    }
}
