package io.github.rivomesh.platform;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.OracleTcpsAddress;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.cdc.GaussTargetProfile;
import io.github.rivomesh.cdc.KafkaTopicMetadata;
import io.github.rivomesh.cdc.NatsJetStreamCdcSource;
import io.github.rivomesh.cdc.OceanBaseProfile;
import io.github.rivomesh.cdc.TargetProduct;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLTimeoutException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Catalog and bounded reads against the endpoint and login saved for a connection. */
final class ConnectionExplorer implements AutoCloseable {
    private static final int PAGE_LIMIT = 50;
    private static final int ROW_LIMIT = 20;
    private static final int COLUMN_LIMIT = 32;
    private static final int CELL_LIMIT = 256;
    private static final int QUERY_SECONDS = 5;
    private static final int REQUEST_SECONDS = 8;
    private static final int SQLSERVER_CANCEL_SECONDS = 2;
    private static final int SQLSERVER_SOCKET_MILLIS = (QUERY_SECONDS + SQLSERVER_CANCEL_SECONDS) * 1000;
    private static final String OMITTED = "[value omitted]";

    private static final Set<String> MYSQL_TEXT = Set.of("char", "varchar", "tinytext", "text", "mediumtext",
            "longtext", "enum", "set", "tinyint", "smallint", "mediumint", "int", "bigint", "decimal",
            "float", "double", "date", "datetime", "timestamp", "time", "year", "json");
    private static final Set<String> POSTGRES_TEXT = Set.of("character", "character varying", "text", "boolean",
            "smallint", "integer", "bigint", "numeric", "real", "double precision", "date", "interval",
            "time without time zone", "time with time zone", "timestamp without time zone", "timestamp with time zone",
            "uuid", "json", "jsonb", "xml", "inet", "cidr", "macaddr", "macaddr8", "bit", "bit varying");
    private static final Set<String> ORACLE_TEXT = Set.of("CHAR", "VARCHAR2", "NCHAR", "NVARCHAR2");
    private static final Set<String> ORACLE_SCALARS = Set.of("NUMBER", "FLOAT", "BINARY_FLOAT", "BINARY_DOUBLE", "DATE");
    private static final Set<String> SQLSERVER_TEXT = Set.of("char", "varchar", "nchar", "nvarchar", "text", "ntext",
            "sysname", "bit", "tinyint", "smallint", "int", "bigint", "decimal", "numeric", "real", "float",
            "smallmoney", "money", "date", "time", "datetime", "datetime2", "datetimeoffset", "smalldatetime",
            "uniqueidentifier");

    enum Kind { CATALOG, SCHEMA, TABLE, COLUMN, STREAM, TOPIC }

    /** The signed cross-node catalog request has no row-preview operation or JDBC address. */
    record BrowseSelection(String catalog, String schema, String table, String after, int limit,
                           @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                           ConnectionCatalog.Format format) {
        BrowseSelection(String catalog, String schema, String table, String after, int limit) {
            this(catalog, schema, table, after, limit, null);
        }
        void validate() {
            if (!identifier(catalog) || !identifier(schema) || !identifier(table) || !identifier(after)
                    || limit < 1 || limit > PAGE_LIMIT
                    || format != null && (table == null || catalog == null || after != null || limit != 1))
                throw invalid();
        }

        private static boolean identifier(String value) {
            return value == null || !value.isEmpty() && value.length() <= 256 && value.indexOf('\0') < 0;
        }
    }

    record Item(String name, String type, Integer position) {}
    record Page(String revision, String nodeId, String observedAt, Kind kind, List<Item> items, String next,
                @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                ConnectionCatalog.Relation relation) {
        Page(String revision, String nodeId, String observedAt, Kind kind, List<Item> items, String next) {
            this(revision, nodeId, observedAt, kind, items, next, null);
        }
    }
    record Preview(String revision, String nodeId, String observedAt, List<String> columns,
                   List<List<String>> rows, boolean truncated) {}

    @FunctionalInterface
    interface Connector {
        Connection open(ConnectionRegistry.Definition definition) throws SQLException;
    }

    @FunctionalInterface
    private interface Read<T> {
        T run(Connection connection) throws SQLException;
    }

    private final Connector connector;
    private final RedisStreamExplorer.Connector redisConnector;
    private final KafkaTopicExplorer.Connector kafkaConnector;
    private final ThreadPoolExecutor reads = new ThreadPoolExecutor(0, 2, 15, TimeUnit.SECONDS,
            new SynchronousQueue<>(), job -> {
                Thread thread = new Thread(job, "rivomesh-connection-explorer");
                thread.setDaemon(true);
                return thread;
            });

    ConnectionExplorer() {
        this(definition -> JdbcConnections.open(PipelineConfig.driver(TargetProduct.valueOf(definition.product())),
                definition.endpoint(), definition.username().isEmpty() ? null : definition.username(), definition.credential(),
                timeoutProperties(definition.product())));
    }

    ConnectionExplorer(Connector connector) {
        this(connector, RedisStreamExplorer::connect);
    }

    ConnectionExplorer(Connector connector, RedisStreamExplorer.Connector redisConnector) {
        this(connector, redisConnector, KafkaTopicMetadata::list);
    }

    ConnectionExplorer(Connector connector, RedisStreamExplorer.Connector redisConnector,
                       KafkaTopicExplorer.Connector kafkaConnector) {
        this.connector = connector;
        this.redisConnector = redisConnector;
        this.kafkaConnector = kafkaConnector;
    }

    static boolean supports(String product) {
        return "REDIS_STREAMS".equals(product) || "KAFKA".equals(product) || "NATS_JETSTREAM".equals(product) || "CLICKHOUSE".equals(product)
                || "DORIS".equals(product) || "HIVE".equals(product) || GbaseCatalog.supports(product) || Profile.find(product) != null;
    }

    static boolean previewSupported(String product) {
        Profile profile = Profile.find(product);
        return profile != null && profile != Profile.GAUSSDB;
    }

    static String capability(String product) {
        if ("REDIS_STREAMS".equals(product)) return "LOCAL_REDIS_STREAMS";
        if ("KAFKA".equals(product)) return "LOCAL_KAFKA_TOPICS";
        if ("NATS_JETSTREAM".equals(product)) return "LOCAL_NATS_STREAMS";
        if ("CLICKHOUSE".equals(product)) return "LOCAL_CLICKHOUSE";
        if ("DORIS".equals(product)) return "LOCAL_DORIS";
        if ("HIVE".equals(product)) return "LOCAL_HIVE";
        if ("KINGBASE".equals(product)) return "LOCAL_KINGBASE";
        if ("GBASE_8A".equals(product)) return "LOCAL_GBASE8A";
        if ("GBASE_8C".equals(product)) return "LOCAL_GBASE8C";
        if ("GBASE_8S".equals(product)) return "LOCAL_GBASE8S";
        if ("DM".equals(product)) return "LOCAL_DM";
        if ("GAUSSDB".equals(product)) return "LOCAL_GAUSSDB";
        return supports(product) ? "LOCAL_JDBC" : "UNAVAILABLE";
    }

    static Map<String, String> timeoutProperties(String product) {
        String seconds = Integer.toString(QUERY_SECONDS);
        String millis = Integer.toString(QUERY_SECONDS * 1000);
        return switch (product) {
            case "MYSQL", "OCEANBASE" -> Map.of("connectTimeout", millis, "socketTimeout", millis);
            case "POSTGRESQL", "OPENGAUSS", "GAUSSDB", "KINGBASE", "GBASE_8C" -> Map.of("loginTimeout", seconds, "connectTimeout", seconds,
                    "socketTimeout", seconds);
            case "ORACLE" -> Map.of("oracle.net.CONNECT_TIMEOUT", millis, "oracle.jdbc.ReadTimeout", millis);
            case "DM" -> Map.of("connectTimeout", millis, "socketTimeout", millis);
            case "SQLSERVER" -> Map.of("loginTimeout", seconds, "socketTimeout", Integer.toString(SQLSERVER_SOCKET_MILLIS),
                    "cancelQueryTimeout", Integer.toString(SQLSERVER_CANCEL_SECONDS));
            default -> Map.of();
        };
    }

    Page browse(ConnectionRegistry.Definition definition, String executor, String catalog, String schema, String table,
                String after, int limit) {
        return browse(definition, executor, catalog, schema, table, after, limit, null);
    }

    private Page browse(ConnectionRegistry.Definition definition, String executor, String catalog, String schema,
                        String table, String after, int limit, ConnectionRegistry.Role role) {
        if (GbaseCatalog.supports(definition.product())) {
            boolean analytical = "GBASE_8A".equals(definition.product());
            var selection = new BrowseSelection(catalog, schema, table, after, limit);
            Kind kind = analytical ? Gbase8aCatalog.kind(selection) : Gbase8sCatalog.kind(selection);
            return execute(() -> GbaseCatalog.open(definition, connection -> page(definition, executor, kind,
                    analytical ? Gbase8aCatalog.browse(connection, kind, catalog, table, after, limit + 1)
                            : Gbase8sCatalog.browse(connection, kind, catalog, schema, table, after, limit + 1), limit)));
        }
        if ("HIVE".equals(definition.product())) {
            Kind kind = HiveCatalog.kind(new BrowseSelection(catalog, schema, table, after, limit));
            if (kind == Kind.TABLE) return execute(() -> {
                var result = HiveCatalog.tablePage(definition, catalog, after, limit);
                return new Page(definition.revision(), executor, Instant.now().toString(), kind, result.items(), result.next());
            });
            return execute(() -> page(definition, executor, kind,
                    HiveCatalog.browse(definition, kind, catalog, table, after, limit + 1), limit));
        }
        if ("DORIS".equals(definition.product())) {
            Kind kind = DorisCatalog.kind(new BrowseSelection(catalog, schema, table, after, limit));
            return execute(() -> page(definition, executor, kind,
                    DorisCatalog.browse(definition, kind, catalog, table, after, limit + 1), limit));
        }
        if ("REDIS_STREAMS".equals(definition.product())) {
            if (catalog != null || schema != null || table != null || limit < 1 || limit > PAGE_LIMIT
                    || after != null && !RedisStreamExplorer.validName(after)) throw invalid();
            return execute(() -> page(definition, executor, Kind.STREAM,
                    RedisStreamExplorer.browse(definition, redisConnector, after, limit + 1), limit));
        }
        if ("KAFKA".equals(definition.product())) {
            if (catalog != null || schema != null || table != null || limit < 1 || limit > PAGE_LIMIT
                    || after != null && !KafkaTopicExplorer.validName(after)) throw invalid();
            return execute(() -> page(definition, executor, Kind.TOPIC,
                    KafkaTopicExplorer.browse(definition, kafkaConnector, role, after, limit + 1), limit));
        }
        if ("NATS_JETSTREAM".equals(definition.product())) {
            if (role != ConnectionRegistry.Role.SOURCE) throw new TaskService.Conflict("CONNECTION_EXPLORER_PROFILE_UNAVAILABLE");
            if (catalog != null || schema != null || table != null || limit < 1 || limit > PAGE_LIMIT
                    || after != null && !natsStream(after)) throw invalid();
            return execute(() -> {
                var streams = NatsJetStreamCdcSource.listStreams(ConnectionRegistry.natsSource(definition.forRole(role)));
                if (streams.size() > 1024) throw new TaskService.Conflict("CONNECTION_EXPLORER_NAMESPACE_TOO_LARGE");
                var items = streams.stream().filter(ConnectionExplorer::natsStream).distinct().sorted()
                        .filter(name -> after == null || name.compareTo(after) > 0).limit(limit + 1L)
                        .map(name -> new Item(name, null, null)).toList();
                return page(definition, executor, Kind.STREAM, items, limit);
            });
        }
        if ("CLICKHOUSE".equals(definition.product())) {
            var selection = new BrowseSelection(catalog, schema, table, after, limit);
            selection.validate();
            if (schema != null || table != null && catalog == null) throw invalid();
            Kind kind = catalog == null ? Kind.CATALOG : table == null ? Kind.TABLE : Kind.COLUMN;
            return execute(() -> page(definition, executor, kind,
                    ClickHouseCatalog.browse(definition, kind, catalog, table, after, limit + 1), limit));
        }
        Profile profile = Profile.require(definition.product());
        Scope scope = Scope.validate(profile, catalog, schema, table);
        Kind kind = scope.kind(profile);
        if (limit < 1 || limit > PAGE_LIMIT || !profile.identifier(after)) throw invalid();
        Object cursor = after;
        if (kind == Kind.COLUMN && after != null) {
            try {
                int position = Integer.parseInt(after);
                if (position < 1 || !after.equals(Integer.toString(position))) throw invalid();
                cursor = position;
            } catch (NumberFormatException failure) {
                throw invalid();
            }
        }
        Object position = cursor;
        return execute(definition, profile, connection -> {
            List<Item> items;
            if (!profile.mysqlDialect() && kind == Kind.CATALOG) {
                String current = profile.catalog(connection);
                items = after == null || current.compareTo(after) > 0 ? List.of(new Item(current, null, null)) : List.of();
            } else {
                profile.requireCatalog(connection, scope.catalog());
                items = items(connection, profile, profile.view(kind, scope, false), null, position, limit + 1);
            }
            return page(definition, executor, kind, items, limit);
        });
    }

    Page catalog(ConnectionRegistry.Definition definition, String executor, BrowseSelection selection) {
        return catalog(definition, executor, selection, null);
    }

    Page catalog(ConnectionRegistry.Definition definition, String executor, BrowseSelection selection,
                 ConnectionRegistry.Role role) {
        selection.validate();
        if (selection.format() == null)
            return browse(definition, executor, selection.catalog(), selection.schema(), selection.table(),
                    selection.after(), selection.limit(), role);
        if (!ConnectionCatalog.supports(definition.product()))
            throw new TaskService.Conflict("CONNECTION_CATALOG_RELATION_UNAVAILABLE");
        if (GbaseCatalog.supports(definition.product())) {
            boolean analytical = "GBASE_8A".equals(definition.product());
            if (analytical) Gbase8aCatalog.kind(selection);
            else Gbase8sCatalog.kind(selection);
            return execute(() -> GbaseCatalog.open(definition, connection -> relationPage(definition, executor,
                    analytical ? Gbase8aCatalog.read(connection, selection.catalog(), selection.table(), selection.format())
                            : Gbase8sCatalog.read(connection, selection.catalog(), selection.schema(), selection.table(),
                                    selection.format()))));
        }
        if ("HIVE".equals(definition.product())) {
            HiveCatalog.kind(selection);
            return execute(() -> relationPage(definition, executor, HiveCatalog.describe(definition,
                    selection.catalog(), selection.table(), selection.format())));
        }
        if ("DORIS".equals(definition.product())) {
            DorisCatalog.kind(selection);
            return execute(() -> relationPage(definition, executor, DorisCatalog.describe(definition,
                    selection.catalog(), selection.table(), selection.format())));
        }
        if ("CLICKHOUSE".equals(definition.product())) {
            if (selection.schema() != null) throw invalid();
            return execute(() -> relationPage(definition, executor, ClickHouseCatalog.describe(definition,
                    selection.catalog(), selection.table(), selection.format())));
        }
        Profile profile = Profile.require(definition.product());
        Scope scope = Scope.validate(profile, selection.catalog(), selection.schema(), selection.table());
        return execute(definition, profile, connection -> {
            profile.requireCatalog(connection, scope.catalog());
            var relations = items(connection, profile, profile.view(Kind.TABLE, scope, false), scope.table(), null, 1);
            if (relations.isEmpty()) throw new IllegalArgumentException("CONNECTION_EXPLORER_TABLE_NOT_VISIBLE");
            ConnectionCatalog.Relation relation;
            try {
                relation = ConnectionCatalog.read(connection, definition.product(), scope.catalog(), scope.schema(),
                        scope.table(), relations.getFirst().type(), selection.format());
            } catch (IllegalArgumentException failed) {
                if ("STRUCTURE_DETAIL_LIMIT".equals(failed.getMessage()))
                    throw new TaskService.Conflict("CONNECTION_EXPLORER_RESPONSE_TOO_LARGE");
                if ("STRUCTURE_TABLE_NOT_VISIBLE".equals(failed.getMessage()))
                    throw new IllegalArgumentException("CONNECTION_EXPLORER_TABLE_NOT_VISIBLE");
                throw failed;
            }
            return relationPage(definition, executor, relation);
        });
    }

    private static Page relationPage(ConnectionRegistry.Definition definition, String executor,
                                     ConnectionCatalog.Relation relation) {
        var page = new Page(definition.revision(), executor, Instant.now().toString(), Kind.TABLE,
                List.of(), null, relation);
        if (io.github.rivomesh.cdc.Codec.encode(page).getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 48 * 1024)
            throw new TaskService.Conflict("CONNECTION_EXPLORER_RESPONSE_TOO_LARGE");
        return page;
    }

    private static boolean natsStream(String value) {
        return value != null && value.matches("[A-Za-z][A-Za-z0-9_-]{0,62}");
    }

    private static Page page(ConnectionRegistry.Definition definition, String executor, Kind kind,
                             List<Item> items, int limit) {
        int size = Math.min(items.size(), limit);
        String next = null;
        if (items.size() > limit) {
            Item last = items.get(size - 1);
            next = kind == Kind.COLUMN ? last.position().toString() : last.name();
        }
        return new Page(definition.revision(), executor, Instant.now().toString(), kind,
                List.copyOf(items.subList(0, size)), next);
    }

    Preview preview(ConnectionRegistry.Definition definition, String executor, String catalog, String schema, String table,
                    int limit) {
        if (List.of("REDIS_STREAMS", "KAFKA", "NATS_JETSTREAM", "CLICKHOUSE", "DORIS", "HIVE", "GAUSSDB").contains(definition.product())
                || GbaseCatalog.supports(definition.product()))
            throw new TaskService.Conflict("CONNECTION_EXPLORER_PREVIEW_UNAVAILABLE");
        Profile profile = Profile.require(definition.product());
        Scope scope = Scope.validate(profile, catalog, schema, table);
        if (scope.kind(profile) != Kind.COLUMN || limit < 1 || limit > ROW_LIMIT) throw invalid();
        return execute(definition, profile, connection -> {
            profile.requireCatalog(connection, scope.catalog());
            var matches = items(connection, profile, profile.view(Kind.TABLE, scope, false), table, null, 1);
            if (matches.isEmpty())
                throw new IllegalArgumentException("CONNECTION_EXPLORER_TABLE_NOT_VISIBLE");
            if (!profile.canPreview(matches.getFirst()))
                throw new TaskService.Conflict("CONNECTION_EXPLORER_PREVIEW_UNAVAILABLE");
            var columns = items(connection, profile, profile.view(Kind.COLUMN, scope, true), null, null, COLUMN_LIMIT + 1);
            if (columns.isEmpty()) throw new TaskService.Conflict("CONNECTION_EXPLORER_PREVIEW_UNAVAILABLE");
            return previewRows(connection, profile, definition.revision(), executor, scope, columns, limit);
        });
    }

    private static Preview previewRows(Connection connection, Profile profile, String revision, String executor,
                                       Scope scope, List<Item> columns, int limit) throws SQLException {
        var selected = columns.stream().limit(COLUMN_LIMIT).toList();
        var expressions = selected.stream().map(profile::projection).toList();
        if (profile == Profile.OCEANBASE && expressions.stream().allMatch("NULL"::equals))
            throw new TaskService.Conflict("CONNECTION_EXPLORER_PREVIEW_UNAVAILABLE");
        var projections = new ArrayList<String>();
        for (int i = 0; i < expressions.size(); i++) projections.add(expressions.get(i) + " AS preview_" + i);
        String owner = profile.mysqlDialect() ? scope.catalog() : scope.schema();
        String sql = profile.select(limit + 1) + String.join(", ", projections) + " FROM " + profile.quote(owner) + "."
                + profile.quote(scope.table()) + profile.limit(limit + 1);
        List<List<String>> rows = new ArrayList<>();
        boolean truncated = columns.size() > COLUMN_LIMIT;
        try (var query = statement(connection, sql, limit + 1); var result = query.executeQuery()) {
            while (result.next()) {
                if (rows.size() == limit) {
                    truncated = true;
                    break;
                }
                List<String> row = new ArrayList<>(selected.size());
                for (int i = 0; i < selected.size(); i++) {
                    if ("NULL".equals(expressions.get(i))) {
                        row.add(OMITTED);
                        continue;
                    }
                    String value = result.getString(i + 1);
                    if (value != null && value.codePointCount(0, value.length()) > CELL_LIMIT) {
                        value = value.substring(0, value.offsetByCodePoints(0, CELL_LIMIT));
                        truncated = true;
                    }
                    row.add(value);
                }
                rows.add(Collections.unmodifiableList(row));
            }
        }
        return new Preview(revision, executor, Instant.now().toString(), selected.stream().map(Item::name).toList(),
                List.copyOf(rows), truncated);
    }

    private <T> T execute(ConnectionRegistry.Definition definition, Profile profile, Read<T> read) {
        return execute(() -> {
            try (var connection = connector.open(definition)) {
                try {
                    connection.setNetworkTimeout(Runnable::run, profile.networkTimeoutMillis());
                } catch (SQLFeatureNotSupportedException unsupported) {
                    // Per-statement and request deadlines also apply.
                }
                profile.verify(connection);
                connection.setAutoCommit(false);
                String readOnly = profile.readOnlyTransaction();
                if (readOnly != null) {
                    try (var transaction = connection.prepareStatement(readOnly)) {
                        transaction.setQueryTimeout(QUERY_SECONDS);
                        transaction.execute();
                    }
                }
                T result = read.run(connection);
                connection.rollback();
                return result;
            } catch (SQLException failure) {
                throw new TaskService.Conflict(errorCode(profile, failure));
            }
        });
    }

    private <T> T execute(Callable<T> read) {
        try {
            var attempt = reads.submit(read);
            try {
                return attempt.get(REQUEST_SECONDS, TimeUnit.SECONDS);
            } catch (TimeoutException timeout) {
                attempt.cancel(true);
                throw new TaskService.Conflict("CONNECTION_EXPLORER_TIMEOUT");
            } catch (InterruptedException interrupted) {
                attempt.cancel(true);
                Thread.currentThread().interrupt();
                throw new ControlStore.Unavailable();
            } catch (ExecutionException failure) {
                if (failure.getCause() instanceof TaskService.Conflict conflict) throw conflict;
                if (failure.getCause() instanceof IllegalArgumentException invalid
                        && "CONNECTION_EXPLORER_TABLE_NOT_VISIBLE".equals(invalid.getMessage())) throw invalid;
                throw new TaskService.Conflict("CONNECTION_EXPLORER_QUERY_FAILED");
            }
        } catch (RejectedExecutionException busy) {
            throw new TaskService.Conflict("CONNECTION_EXPLORER_BUSY");
        }
    }

    private static String errorCode(Profile profile, SQLException failure) {
        if (failure instanceof JdbcConnections.DriverFailure) return "CONNECTION_EXPLORER_DRIVER_UNAVAILABLE";
        if (profile == Profile.ORACLE && OracleTcpsAddress.tlsRejected(failure)) return "CONNECTION_TLS_REJECTED";
        String state = failure.getSQLState();
        int code = failure.getErrorCode();
        if (profile == Profile.OCEANBASE && ("0A000".equals(state) || code == 1193 || code == 1305))
            return "CONNECTION_EXPLORER_PROFILE_MISMATCH";
        if (failure instanceof SQLTimeoutException || "57014".equals(state) || "HYT00".equals(state) || "HYT01".equals(state)
                || code == 3024 || profile == Profile.ORACLE && code == 1013 || profile == Profile.SQLSERVER && code == 1222)
            return "CONNECTION_EXPLORER_TIMEOUT";
        if (state != null && state.startsWith("28") || profile == Profile.ORACLE && code == 1017
                || profile == Profile.SQLSERVER && code == 18456)
            return "CONNECTION_EXPLORER_AUTHENTICATION_REJECTED";
        if ("42501".equals(state) || profile.mysqlDialect() && (code == 1044 || code == 1142 || code == 1143)
                || profile == Profile.ORACLE && (code == 942 || code == 1031)
                || profile == Profile.SQLSERVER && (code == 229 || code == 230 || code == 916))
            return "CONNECTION_EXPLORER_FORBIDDEN";
        if (state != null && state.startsWith("08")) return "CONNECTION_EXPLORER_NETWORK_UNAVAILABLE";
        return "CONNECTION_EXPLORER_QUERY_FAILED";
    }

    private static List<Item> items(Connection connection, Profile profile, CatalogView view, String exact, Object after,
                                    int limit) throws SQLException {
        boolean columns = !view.position().equals("NULL");
        String order = columns ? view.position() : profile.binary(view.name());
        var filters = new ArrayList<>(view.filters());
        var parameters = new ArrayList<Object>(view.parameters());
        if (exact != null) {
            filters.add(order + " = " + profile.binary("?"));
            parameters.add(exact);
        }
        if (after != null) {
            filters.add(order + " > " + (columns ? "?" : profile.binary("?")));
            parameters.add(after);
        }
        String sql = profile.select(limit) + view.name() + " AS explorer_name, " + view.type() + " AS explorer_type, "
                + view.position() + " AS explorer_position FROM " + view.source()
                + (filters.isEmpty() ? "" : " WHERE " + String.join(" AND ", filters))
                + " ORDER BY " + order + profile.limit(limit);
        var items = new ArrayList<Item>();
        try (var query = statement(connection, sql, limit)) {
            for (int i = 0; i < parameters.size(); i++) {
                Object parameter = parameters.get(i);
                if (profile == Profile.SQLSERVER && parameter instanceof String name) query.setNString(i + 1, name);
                else query.setObject(i + 1, parameter);
            }
            try (var rows = query.executeQuery()) {
                while (items.size() < limit && rows.next())
                    items.add(new Item(rows.getString(1), rows.getString(2), columns ? rows.getInt(3) : null));
            }
        }
        return items;
    }

    private static PreparedStatement statement(Connection connection, String sql, int limit) throws SQLException {
        var query = connection.prepareStatement(sql);
        try {
            query.setQueryTimeout(QUERY_SECONDS);
            query.setMaxRows(limit);
            return query;
        } catch (SQLException | RuntimeException failure) {
            try {
                query.close();
            } catch (SQLException closing) {
                failure.addSuppressed(closing);
            }
            throw failure;
        }
    }

    private record CatalogView(String source, String name, String type, String position, List<String> filters,
                               List<String> parameters) {}

    private record Scope(String catalog, String schema, String table) {
        static Scope validate(Profile profile, String catalog, String schema, String table) {
            if (!profile.identifier(catalog) || !profile.identifier(schema) || !profile.identifier(table)
                    || catalog == null && (schema != null || table != null)
                    || (profile.mysqlDialect() ? schema != null : table != null && schema == null)) throw invalid();
            return new Scope(catalog, schema, table);
        }

        Kind kind(Profile profile) {
            if (catalog == null) return Kind.CATALOG;
            if (table != null) return Kind.COLUMN;
            return schema == null && !profile.mysqlDialect() ? Kind.SCHEMA : Kind.TABLE;
        }
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("CONNECTION_EXPLORER_SELECTION_INVALID");
    }

    private enum Profile {
        MYSQL, OCEANBASE, POSTGRESQL, OPENGAUSS, GAUSSDB, ORACLE, SQLSERVER, KINGBASE, GBASE_8C, DM;

        private static final String SQLSERVER_RELATIONS = "o.type IN ('U', 'V') AND o.is_ms_shipped = 0";
        private static final String SQLSERVER_OBJECTS = "sys.objects AS o JOIN sys.schemas AS s ON s.schema_id = o.schema_id";
        private static final String SQLSERVER_QUALIFIED = "QUOTENAME(s.name) + N'.' + QUOTENAME(o.name)";
        private static final String SQLSERVER_PERMISSION_COLUMN = "CASE WHEN CHARINDEX(N'[', c.name) > 0"
                + " OR CHARINDEX(N']', c.name) > 0 OR CHARINDEX(N'\"', c.name) > 0 OR CHARINDEX(N'.', c.name) > 0"
                + " OR DATALENGTH(c.name) <> DATALENGTH(LTRIM(RTRIM(c.name))) THEN QUOTENAME(c.name) ELSE c.name END";
        private static final String ORACLE_OBJECTS = "object_type IN ('TABLE', 'VIEW', 'MATERIALIZED VIEW')";
        private static final String GAUSSDB_OBJECTS = "pg_catalog.pg_class AS c JOIN pg_catalog.pg_namespace AS s ON s.oid=c.relnamespace";
        private static final String GAUSSDB_RELATIONS = "c.relkind IN ('r','v','m','f','p')";
        private static final String GAUSSDB_OBJECT_ACCESS = "(pg_catalog.has_any_column_privilege(c.oid,'SELECT,INSERT,UPDATE,REFERENCES')"
                + " OR pg_catalog.has_table_privilege(c.oid,'DELETE,TRUNCATE,TRIGGER'))";
        private static final String ORACLE_TABLES = """
                (SELECT owner, object_name,
                        CASE MAX(CASE object_type WHEN 'MATERIALIZED VIEW' THEN 3 WHEN 'VIEW' THEN 2 ELSE 1 END)
                            WHEN 3 THEN 'MATERIALIZED VIEW' WHEN 2 THEN 'VIEW' ELSE 'TABLE' END AS object_kind
                   FROM all_objects
                  WHERE %s
                  GROUP BY owner, object_name)
                """.formatted(ORACLE_OBJECTS);

        static Profile find(String product) {
            return switch (product) {
                case "MYSQL" -> MYSQL;
                case "OCEANBASE" -> OCEANBASE;
                case "POSTGRESQL" -> POSTGRESQL;
                case "OPENGAUSS" -> OPENGAUSS;
                case "GAUSSDB" -> GAUSSDB;
                case "KINGBASE" -> KINGBASE;
                case "GBASE_8C" -> GBASE_8C;
                case "DM" -> DM;
                case "ORACLE" -> ORACLE;
                case "SQLSERVER" -> SQLSERVER;
                default -> null;
            };
        }

        static Profile require(String product) {
            Profile profile = find(product);
            if (profile == null) throw new TaskService.Conflict("CONNECTION_EXPLORER_UNAVAILABLE");
            return profile;
        }

        void verify(Connection connection) throws SQLException {
            try {
                if (this == OPENGAUSS) GaussTargetProfile.check(connection, TargetProduct.OPENGAUSS);
                if (this == GAUSSDB) GaussTargetProfile.check(connection, TargetProduct.GAUSSDB);
                if (vendorPg()) PgVendorCatalog.verify(connection, this == KINGBASE);
                if (this == DM) DmCatalog.verify(connection);
                if (this == OCEANBASE) OceanBaseProfile.check(connection);
            } catch (IllegalArgumentException | IllegalStateException mismatch) {
                throw new TaskService.Conflict("CONNECTION_EXPLORER_PROFILE_MISMATCH");
            }
        }

        boolean mysqlDialect() {
            return this == MYSQL || this == OCEANBASE;
        }

        boolean vendorPg() {
            return this == KINGBASE || this == GBASE_8C;
        }

        boolean canPreview(Item table) {
            return switch (this) {
                case SQLSERVER -> "TABLE".equals(table.type());
                case OCEANBASE -> "BASE TABLE".equals(table.type());
                case KINGBASE, GBASE_8C, DM, GAUSSDB -> false;
                default -> true;
            };
        }

        String catalog(Connection connection) throws SQLException {
            String name;
            String sql = switch (this) {
                case ORACLE -> "SELECT SYS_CONTEXT('USERENV','CON_NAME') FROM dual";
                case DM -> "SELECT SYS_CONTEXT('USERENV','DB_NAME') FROM DUAL";
                case SQLSERVER -> "SELECT DB_NAME()";
                case OPENGAUSS, GAUSSDB, KINGBASE, GBASE_8C -> "SELECT pg_catalog.current_database()";
                default -> null;
            };
            if (sql != null) {
                try (var query = statement(connection, sql, 1);
                     var row = query.executeQuery()) {
                    name = row.next() ? row.getString(1) : null;
                }
            } else {
                name = connection.getCatalog();
            }
            if (name == null || name.isEmpty()) throw new TaskService.Conflict("CONNECTION_EXPLORER_SCOPE_UNAVAILABLE");
            return name;
        }

        void requireCatalog(Connection connection, String selected) throws SQLException {
            if (!mysqlDialect() && !catalog(connection).equals(selected))
                throw new TaskService.Conflict("CONNECTION_EXPLORER_SCOPE_NOT_VISIBLE");
        }

        CatalogView view(Kind kind, Scope scope, boolean preview) {
            if (this == SQLSERVER) return sqlServerView(kind, scope, preview);
            if (this == DM) return dmView(kind, scope);
            if (kind == Kind.CATALOG) {
                return new CatalogView("information_schema.schemata", "schema_name", "NULL", "NULL", List.of(), List.of());
            }
            if (kind == Kind.SCHEMA) {
                if (this == OPENGAUSS || this == GAUSSDB || vendorPg()) {
                    // The information_schema view requires owner-role membership, even for schemas granting USAGE.
                    return new CatalogView("pg_catalog.pg_namespace", "nspname", "NULL", "NULL", List.of(
                            "pg_catalog.has_schema_privilege(oid, 'USAGE')", "NOT pg_catalog.pg_is_other_temp_schema(oid)"), List.of());
                }
                return this == ORACLE
                        ? new CatalogView("(SELECT DISTINCT owner FROM all_objects WHERE " + ORACLE_OBJECTS + ")",
                                "owner", "NULL", "NULL", List.of(), List.of())
                        : new CatalogView("information_schema.schemata", "schema_name", "NULL", "NULL", List.of(), List.of());
            }
            if (this == GAUSSDB) return gaussdbView(kind, scope);
            String selected = mysqlDialect() ? scope.catalog() : scope.schema();
            var filters = new ArrayList<>(List.of(match(this == ORACLE ? "owner" : "table_schema")));
            if (this == OPENGAUSS || vendorPg()) filters.add("pg_catalog.has_schema_privilege(table_schema, 'USAGE')");
            if (kind == Kind.TABLE) {
                return this == ORACLE
                        ? new CatalogView(ORACLE_TABLES, "object_name", "object_kind", "NULL", filters, List.of(selected))
                        : new CatalogView("information_schema.tables", "table_name", "table_type", "NULL", filters,
                                List.of(selected));
            }
            filters.add(match("table_name"));
            if (this == ORACLE) filters.add("column_id IS NOT NULL");
            if (preview && this == MYSQL) filters.add("FIND_IN_SET('select', privileges) > 0");
            if (preview && this == OCEANBASE) {
                filters.add("FIND_IN_SET('select', LOWER(privileges)) > 0");
                filters.add("generation_expression = ''");
            }
            if (preview && (this == POSTGRESQL || this == OPENGAUSS))
                filters.add("pg_catalog.has_column_privilege(pg_catalog.format('%I.%I', table_schema, table_name), column_name, 'SELECT')");
            return new CatalogView(this == ORACLE ? "all_tab_columns" : "information_schema.columns", "column_name",
                    "data_type", this == ORACLE ? "column_id" : "ordinal_position", filters, List.of(selected, scope.table()));
        }

        private CatalogView gaussdbView(Kind kind, Scope scope) {
            var filters = new ArrayList<>(List.of(match("s.nspname"), GAUSSDB_RELATIONS,
                    "pg_catalog.has_schema_privilege(s.oid,'USAGE')", GAUSSDB_OBJECT_ACCESS));
            if (kind == Kind.TABLE) {
                return new CatalogView(GAUSSDB_OBJECTS, "c.relname", "CASE c.relkind WHEN 'v' THEN 'VIEW' "
                        + "WHEN 'm' THEN 'MATERIALIZED VIEW' WHEN 'f' THEN 'FOREIGN TABLE' ELSE 'BASE TABLE' END",
                        "NULL", filters, List.of(scope.schema()));
            }
            filters.add(match("c.relname"));
            filters.add("a.attnum>0 AND NOT a.attisdropped");
            filters.add("pg_catalog.has_column_privilege(c.oid,a.attnum,'SELECT,INSERT,UPDATE,REFERENCES')");
            return new CatalogView(GAUSSDB_OBJECTS + " JOIN pg_catalog.pg_attribute AS a ON a.attrelid=c.oid",
                    "a.attname", "pg_catalog.format_type(a.atttypid,a.atttypmod)", "a.attnum",
                    filters, List.of(scope.schema(), scope.table()));
        }

        private CatalogView sqlServerView(Kind kind, Scope scope, boolean preview) {
            if (kind == Kind.SCHEMA) {
                String visible = "(HAS_PERMS_BY_NAME(QUOTENAME(s.name), 'SCHEMA', 'ANY') = 1"
                        + " OR EXISTS (SELECT 1 FROM sys.objects AS o WHERE o.schema_id = s.schema_id AND "
                        + SQLSERVER_RELATIONS + "))";
                return new CatalogView("sys.schemas AS s", "s.name", "NULL", "NULL", List.of(visible), List.of());
            }
            String schema = match("s.name");
            if (kind == Kind.TABLE) {
                return new CatalogView(SQLSERVER_OBJECTS, "o.name", "CASE o.type WHEN 'U' THEN 'TABLE' ELSE 'VIEW' END",
                        "NULL", List.of(schema, SQLSERVER_RELATIONS), List.of(scope.schema()));
            }
            var columns = new ArrayList<>(List.of(schema, match("o.name"), SQLSERVER_RELATIONS, "c.is_hidden = 0"));
            String type = "t.name";
            if (preview) {
                columns.add("o.type = 'U' AND c.is_computed = 0");
                // HAS_PERMS_BY_NAME takes a sysname. Never let a truncated qualified name stand in for the object.
                columns.add("DATALENGTH(" + SQLSERVER_QUALIFIED + ") <= 256");
                columns.add("DATALENGTH(" + SQLSERVER_PERMISSION_COLUMN + ") <= 256");
                columns.add("HAS_PERMS_BY_NAME(" + SQLSERVER_QUALIFIED + ", 'OBJECT', 'SELECT', "
                        + SQLSERVER_PERMISSION_COLUMN + ", 'COLUMN') = 1");
                type = "CASE WHEN t.is_user_defined = 0 AND t.is_assembly_type = 0 AND c.encryption_type IS NULL THEN t.name END";
            }
            return new CatalogView(SQLSERVER_OBJECTS + " JOIN sys.columns AS c ON c.object_id = o.object_id"
                    + " LEFT JOIN sys.types AS t ON t.user_type_id = c.user_type_id", "c.name", type, "c.column_id",
                    columns, List.of(scope.schema(), scope.table()));
        }

        private CatalogView dmView(Kind kind, Scope scope) {
            String relation = "object_type IN ('TABLE','VIEW')";
            if (kind == Kind.SCHEMA) return new CatalogView("(SELECT DISTINCT owner FROM all_objects WHERE "
                    + relation + ")", "owner", "NULL", "NULL", List.of(), List.of());
            if (kind == Kind.TABLE) return new CatalogView("all_objects", "object_name", "object_type", "NULL",
                    List.of("owner=?", relation), List.of(scope.schema()));
            return new CatalogView("all_tab_columns", "column_name", "data_type", "column_id",
                    List.of("owner=?", "table_name=?", "column_id IS NOT NULL"), List.of(scope.schema(), scope.table()));
        }

        String binary(String expression) {
            return switch (this) {
                case MYSQL, OCEANBASE -> "CAST(" + expression + " AS BINARY)";
                case POSTGRESQL, OPENGAUSS, GAUSSDB, KINGBASE, GBASE_8C -> "CAST(" + expression + " AS text) COLLATE \"C\"";
                case ORACLE -> "NLSSORT(" + expression + ", 'NLS_SORT=BINARY')";
                case SQLSERVER -> "CONVERT(varbinary(256), " + expression + ")";
                case DM -> expression;
            };
        }

        String match(String expression) {
            return binary(expression) + " = " + binary("?");
        }

        boolean identifier(String value) {
            return value == null || !value.isEmpty() && value.length() <= (this == SQLSERVER || this == DM ? 128 : 256)
                    && value.indexOf('\0') < 0;
        }

        String select(int limit) {
            return this == SQLSERVER ? "SELECT TOP (" + limit + ") " : "SELECT ";
        }

        String limit(int limit) {
            return switch (this) {
                case ORACLE, DM -> " FETCH FIRST " + limit + " ROWS ONLY";
                case SQLSERVER -> "";
                default -> " LIMIT " + limit;
            };
        }

        String readOnlyTransaction() {
            return switch (this) {
                case MYSQL, OCEANBASE -> "START TRANSACTION READ ONLY";
                case SQLSERVER -> null; // SQL Server has no read-only transaction mode.
                default -> "SET TRANSACTION READ ONLY";
            };
        }

        int networkTimeoutMillis() {
            return this == SQLSERVER ? SQLSERVER_SOCKET_MILLIS : QUERY_SECONDS * 1000;
        }

        String quote(String name) {
            if (this == SQLSERVER) return "[" + name.replace("]", "]]") + "]";
            String marker = mysqlDialect() ? "`" : "\"";
            return marker + name.replace(marker, marker + marker) + marker;
        }

        String projection(Item column) {
            String field = quote(column.name());
            String type = column.type();
            if (type == null) return "NULL";
            int cap = CELL_LIMIT + 1;
            return switch (this) {
                case MYSQL, OCEANBASE -> MYSQL_TEXT.contains(type.toLowerCase(Locale.ROOT))
                        ? "LEFT(CAST(" + field + " AS CHAR CHARACTER SET utf8mb4), " + cap + ")" : "NULL";
                case POSTGRESQL, OPENGAUSS, KINGBASE, GBASE_8C -> POSTGRES_TEXT.contains(type)
                        ? "LEFT(CAST(" + field + " AS text), " + cap + ")" : "NULL";
                case ORACLE -> oracleProjection(type, field, cap);
                // The server can count UTF-16 units or full characters depending on the column collation.
                case SQLSERVER -> SQLSERVER_TEXT.contains(type)
                        ? "LEFT(CONVERT(nvarchar(max), " + field + "), " + (CELL_LIMIT * 2 + 1) + ")" : "NULL";
                case DM, GAUSSDB -> "NULL";
            };
        }

        private static String oracleProjection(String type, String field, int cap) {
            if (ORACLE_TEXT.contains(type)) return "SUBSTR(" + field + ", 1, " + cap + ")";
            if (ORACLE_SCALARS.contains(type) || type.startsWith("TIMESTAMP(") || type.startsWith("INTERVAL "))
                return "SUBSTR(TO_CHAR(" + field + "), 1, " + cap + ")";
            return "NULL";
        }
    }

    @Override public void close() {
        reads.shutdownNow();
    }
}
