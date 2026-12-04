package io.github.rivomesh.platform;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.OracleTcpsAddress;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.AnalyticalCatalog;
import io.github.rivomesh.api.AnalyticalTargetProvider;
import io.github.rivomesh.api.NativeSnapshotProvider;
import io.github.rivomesh.cdc.ClickHouseCatalog;
import io.github.rivomesh.cdc.DorisCatalog;
import io.github.rivomesh.cdc.GaussTargetProfile;
import io.github.rivomesh.cdc.HBaseRest;
import io.github.rivomesh.cdc.KafkaTopicMetadata;
import io.github.rivomesh.cdc.NativeSnapshots;
import io.github.rivomesh.cdc.NatsSourceBinding;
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
        T run(Connection connection, Profile profile) throws SQLException;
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
        this(definition -> "IBM_DB2".equals(definition.product()) ? Db2Catalog.open(definition)
                : JdbcConnections.open(PipelineConfig.driver(TargetProduct.valueOf(definition.product())),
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
        return MountedFileWorkspace.supports(product) || io.github.rivomesh.cdc.JdbcTargets.external(product) || "PARQUET".equals(product) || NativeSnapshotWorkspace.available(product) || "HBASE".equals(product) || "MONGODB".equals(product) || "OSCAR".equals(product) || "REDIS_STREAMS".equals(product) || "KAFKA".equals(product) || "NATS_JETSTREAM".equals(product) || "CLICKHOUSE".equals(product)
                || "DORIS".equals(product) || "STARROCKS".equals(product) || "HIVE".equals(product) || GbaseCatalog.supports(product) || Profile.find(product) != null;
    }

    static boolean previewSupported(String product) {
        Profile profile = Profile.find(product);
        return profile != null && !Set.of(Profile.IBM_DB2, Profile.GREENPLUM, Profile.CLOUDBERRY, Profile.SAP_HANA).contains(profile);
    }

    static String capability(String product) {
        if (io.github.rivomesh.cdc.JdbcTargets.external(product))
            return io.github.rivomesh.cdc.JdbcTargets.find(product).problem() == null ? "LOCAL_JDBC" : "UNAVAILABLE";
        if ("REDIS_STREAMS".equals(product)) return "LOCAL_REDIS_STREAMS";
        if ("KAFKA".equals(product)) return "LOCAL_KAFKA_TOPICS";
        if ("NATS_JETSTREAM".equals(product)) return "LOCAL_NATS_STREAMS";
        if ("CLICKHOUSE".equals(product)) return "LOCAL_CLICKHOUSE";
        if ("DORIS".equals(product)) return "LOCAL_DORIS";
        if ("STARROCKS".equals(product)) return "LOCAL_STARROCKS";
        if ("MONGODB".equals(product)) return "LOCAL_MONGODB";
        if ("HBASE".equals(product)) return "LOCAL_HBASE";
        if (NativeSnapshots.supports(product)) {
            if (!NativeSnapshotWorkspace.available(product)) return "UNAVAILABLE";
            return NativeSnapshots.legacy(product) ? "LOCAL_" + product : "LOCAL_NATIVE_SNAPSHOT";
        }
        if ("PARQUET".equals(product)) return "LOCAL_PARQUET";
        if (MountedFileWorkspace.supports(product)) return "LOCAL_MOUNTED_FILES";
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
            case "SAP_HANA" -> Map.of("connectTimeout", millis, "communicationTimeout", millis);
            case "MYSQL", "OCEANBASE", "POLARDB", "MARIADB", "PERCONA_SERVER", "TIDB", "DORIS", "STARROCKS" -> Map.of("connectTimeout", millis, "socketTimeout", millis);
            case "POSTGRESQL", "OPENGAUSS", "GAUSSDB", "KINGBASE", "GBASE_8C", "GREENPLUM", "CLOUDBERRY" -> Map.of("loginTimeout", seconds, "connectTimeout", seconds,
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
        if (io.github.rivomesh.cdc.JdbcTargets.external(definition.product())) {
            if (role != null && role != ConnectionRegistry.Role.SINK)
                throw new TaskService.Conflict("CONNECTION_EXPLORER_PROFILE_UNAVAILABLE");
            if (schema != null || table != null || limit < 1 || limit > PAGE_LIMIT || !BrowseSelection.identifier(after) || !BrowseSelection.identifier(catalog)) throw invalid();
            return execute(() -> {
                var provider = io.github.rivomesh.cdc.JdbcTargets.require(definition.product()).provider();
                try (var connection = ConnectionRegistry.openJdbcTarget(definition)) {
                    connection.setReadOnly(true);
                    String database = provider.inspect(connection).name();
                    if (catalog == null) {
                        var items = after == null || database.compareTo(after) > 0
                                ? List.of(new Item(database, null, null)) : List.<Item>of();
                        return page(definition, executor, Kind.CATALOG, items, limit);
                    }
                    if (!database.equals(catalog)) throw invalid();
                    var items = provider.schemas(connection, after, limit + 1).stream()
                            .map(name -> new Item(name, null, null)).toList();
                    return page(definition, executor, Kind.SCHEMA, items, limit);
                }
            });
        }
        if (MountedFileWorkspace.supports(definition.product())) {
            var selection = new BrowseSelection(catalog, schema, table, after, limit);
            selection.validate();
            String namespace = io.github.rivomesh.cdc.SnapshotFiles.require(definition.product()).profile().namespace();
            if (schema != null || table != null || catalog != null && !namespace.equals(catalog)) throw invalid();
            Kind kind = catalog == null ? Kind.CATALOG : Kind.TABLE;
            return execute(() -> page(definition, executor, kind, MountedFileWorkspace.catalog(definition, selection, namespace), limit));
        }
        if ("PARQUET".equals(definition.product())) {
            var selection = new BrowseSelection(catalog, schema, table, after, limit);
            selection.validate();
            if (schema != null || table != null || catalog != null && !"parquet".equals(catalog)) throw invalid();
            Kind kind = catalog == null ? Kind.CATALOG : Kind.TABLE;
            return execute(() -> page(definition, executor, kind, NativeDataWorkspace.parquetCatalog(definition, selection), limit));
        }
        if (NativeSnapshots.supports(definition.product())) {
            var selection = new BrowseSelection(catalog, schema, table, after, limit);
            selection.validate();
            var provider = NativeSnapshots.require(definition.product());
            if (schema != null || table != null) throw invalid();
            Kind kind = catalog == null ? Kind.CATALOG : Kind.TABLE;
            var scope = new NativeSnapshotProvider.CatalogSelection(catalog, schema, table, after, limit);
            return execute(() -> {
                try {
                    var items = provider.catalog(NativeSnapshotWorkspace.login(definition), scope).stream()
                            .map(item -> new Item(item.name(), item.kind(), item.ordinal())).toList();
                    return page(definition, executor, kind, items, limit);
                } catch (IllegalArgumentException invalid) {
                    throw invalid();
                } catch (Exception failure) {
                    throw new TaskService.Conflict(NativeSnapshotWorkspace.error(failure, "CONNECTION_EXPLORER_QUERY_FAILED"));
                }
            });
        }
        if ("HBASE".equals(definition.product())) {
            var selection = new BrowseSelection(catalog, schema, table, after, limit);
            selection.validate();
            if (schema != null || table != null && (!HBaseRest.namespace(catalog) || "hbase".equals(catalog)
                    || !HBaseRest.table(table) || after != null && !after.matches("[1-9][0-9]{0,8}"))) throw invalid();
            Kind kind = catalog == null ? Kind.CATALOG : table == null ? Kind.TABLE : Kind.COLUMN;
            return execute(() -> page(definition, executor, kind, NativeDataWorkspace.hbaseCatalog(definition, selection), limit));
        }
        if ("MONGODB".equals(definition.product())) {
            var selection = new BrowseSelection(catalog, schema, table, after, limit);
            selection.validate();
            if (schema != null || table != null) throw invalid();
            Kind kind = catalog == null ? Kind.CATALOG : Kind.TABLE;
            return execute(() -> page(definition, executor, kind, NativeDataWorkspace.mongoCatalog(definition, selection), limit));
        }
        if ("OSCAR".equals(definition.product())) {
            var selection = new BrowseSelection(catalog, schema, table, after, limit);
            selection.validate();
            if (table != null || schema != null && catalog == null) throw invalid();
            Kind kind = catalog == null ? Kind.CATALOG : schema == null ? Kind.SCHEMA : Kind.TABLE;
            return execute(() -> page(definition, executor, kind, OscarCatalog.browse(definition, selection, kind), limit));
        }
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
        if ("STARROCKS".equals(definition.product())) {
            var selection = new BrowseSelection(catalog, schema, table, after, limit);
            selection.validate();
            if (schema != null || table != null && catalog == null) throw invalid();
            Kind kind = catalog == null ? Kind.CATALOG : table == null ? Kind.TABLE : Kind.COLUMN;
            return execute(() -> page(definition, executor, kind, StarRocksCatalog.browse(definition, selection, kind), limit));
        }
        if ("DORIS".equals(definition.product())) {
            Kind kind = dorisKind(new BrowseSelection(catalog, schema, table, after, limit));
            return execute(() -> page(definition, executor, kind,
                    analyticalItems(DorisCatalog.browse(analyticalLogin(definition),
                            AnalyticalCatalog.Kind.valueOf(kind.name()), catalog, table, after, limit + 1)), limit));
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
                var streams = NatsSourceBinding.listStreams(ConnectionRegistry.natsSource(definition.forRole(role)));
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
                    analyticalItems(ClickHouseCatalog.browse(analyticalLogin(definition),
                            AnalyticalCatalog.Kind.valueOf(kind.name()), catalog, table, after, limit + 1)), limit));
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
        return execute(definition, profile, (connection, profileForNode) -> {
            List<Item> items;
            if (!profileForNode.mysqlDialect() && kind == Kind.CATALOG) {
                String current = profileForNode.catalog(connection);
                items = after == null || current.compareTo(after) > 0 ? List.of(new Item(current, null, null)) : List.of();
            } else {
                profileForNode.requireCatalog(connection, scope.catalog());
                items = items(connection, profileForNode, profileForNode.view(kind, scope, false), null, position, limit + 1);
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
            dorisKind(selection);
            return execute(() -> relationPage(definition, executor, analyticalRelation(DorisCatalog.describe(
                    analyticalLogin(definition), selection.catalog(), selection.table(),
                    selection.format() == ConnectionCatalog.Format.POSTGRESQL), selection.format())));
        }
        if ("CLICKHOUSE".equals(definition.product())) {
            if (selection.schema() != null) throw invalid();
            return execute(() -> relationPage(definition, executor, analyticalRelation(ClickHouseCatalog.describe(
                    analyticalLogin(definition), selection.catalog(), selection.table(),
                    selection.format() == ConnectionCatalog.Format.POSTGRESQL), selection.format())));
        }
        Profile profile = Profile.require(definition.product());
        Scope scope = Scope.validate(profile, selection.catalog(), selection.schema(), selection.table());
        return execute(definition, profile, (connection, profileForNode) -> {
            profileForNode.requireCatalog(connection, scope.catalog());
            var relations = items(connection, profileForNode, profileForNode.view(Kind.TABLE, scope, false), scope.table(), null, 1);
            if (relations.isEmpty()) throw new IllegalArgumentException("CONNECTION_EXPLORER_TABLE_NOT_VISIBLE");
            ConnectionCatalog.Relation relation;
            try {
                relation = ConnectionCatalog.read(connection, definition.product(), scope.catalog(), scope.schema(),
                        scope.table(), relations.getFirst().type(), selection.format(), profileForNode == Profile.GAUSS_STANDALONE);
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
        if (List.of("REDIS_STREAMS", "KAFKA", "NATS_JETSTREAM", "CLICKHOUSE", "DORIS", "HIVE").contains(definition.product())
                || GbaseCatalog.supports(definition.product()))
            throw new TaskService.Conflict("CONNECTION_EXPLORER_PREVIEW_UNAVAILABLE");
        Profile profile = Profile.require(definition.product());
        Scope scope = Scope.validate(profile, catalog, schema, table);
        if (scope.kind(profile) != Kind.COLUMN || limit < 1 || limit > ROW_LIMIT) throw invalid();
        return execute(definition, profile, (connection, profileForNode) -> {
            if (profileForNode == Profile.GAUSSDB)
                throw new TaskService.Conflict("CONNECTION_EXPLORER_PREVIEW_UNAVAILABLE");
            profileForNode.requireCatalog(connection, scope.catalog());
            var matches = items(connection, profileForNode, profileForNode.view(Kind.TABLE, scope, false), table, null, 1);
            if (matches.isEmpty())
                throw new IllegalArgumentException("CONNECTION_EXPLORER_TABLE_NOT_VISIBLE");
            if (!profileForNode.canPreview(matches.getFirst()))
                throw new TaskService.Conflict("CONNECTION_EXPLORER_PREVIEW_UNAVAILABLE");
            var columns = items(connection, profileForNode, profileForNode.view(Kind.COLUMN, scope, true), null, null, COLUMN_LIMIT + 1);
            if (columns.isEmpty()) throw new TaskService.Conflict("CONNECTION_EXPLORER_PREVIEW_UNAVAILABLE");
            return previewRows(connection, profileForNode, definition.revision(), executor, scope, columns, limit);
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
                Profile profileForNode = profile.verify(connection);
                var product = TargetProduct.valueOf(definition.product());
                if (product.mysqlVariant() && profile == Profile.MYSQL)
                    io.github.rivomesh.cdc.MysqlVariantProfile.verify(connection, product);
                // Db2 catalog reads consist of bounded SELECTs in auto-commit mode.
                if (profileForNode == Profile.IBM_DB2) return read.run(connection, profileForNode);
                connection.setAutoCommit(false);
                String readOnly = product == TargetProduct.TIDB ? null : profileForNode.readOnlyTransaction();
                if (readOnly != null) {
                    try (var transaction = connection.prepareStatement(readOnly)) {
                        transaction.setQueryTimeout(QUERY_SECONDS);
                        transaction.execute();
                    }
                }
                T result = read.run(connection, profileForNode);
                connection.rollback();
                return result;
            } catch (SQLException failure) {
                throw new TaskService.Conflict(errorCode(profile, failure));
            }
        });
    }

    private static Kind dorisKind(BrowseSelection selection) {
        selection.validate();
        if (selection.schema() != null || selection.table() != null && selection.catalog() == null)
            throw invalid();
        if (selection.table() != null && selection.format() == null) DorisCatalog.afterPosition(selection.after());
        return selection.catalog() == null ? Kind.CATALOG : selection.table() == null ? Kind.TABLE : Kind.COLUMN;
    }

    static AnalyticalTargetProvider.Login analyticalLogin(ConnectionRegistry.Definition definition) {
        return new AnalyticalTargetProvider.Login(definition.endpoint(), definition.username(), definition.credential());
    }

    private static List<Item> analyticalItems(List<AnalyticalCatalog.Item> items) {
        return items.stream().map(item -> new Item(item.name(), item.type(), item.position())).toList();
    }

    private static ConnectionCatalog.Relation analyticalRelation(AnalyticalCatalog.Relation relation,
                                                                  ConnectionCatalog.Format format) {
        var columns = relation.columns().stream().map(column -> {
            var projection = column.projection();
            return new ConnectionCatalog.Column(column.name(), column.nativeType(), column.position(), column.nullable(),
                    column.comment(), column.defaultExpression(), column.generatedExpression(), column.attributes(),
                    projection == null ? null : new ConnectionCatalog.Projection(projection.type(), projection.status(),
                            projection.reason()));
        }).toList();
        return new ConnectionCatalog.Relation(relation.catalog(), null,
                format == ConnectionCatalog.Format.POSTGRESQL ? "public" : null, relation.table(), relation.type(), format,
                relation.comment(), relation.viewDefinition(), columns, relation.constraintsAndIndexes(), relation.unavailable(),
                relation.textTruncated());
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
                if (failure.getCause() instanceof AnalyticalCatalog.Conflict conflict)
                    throw new TaskService.Conflict(conflict.getMessage());
                if (failure.getCause() instanceof IllegalArgumentException invalid
                        && ("CONNECTION_EXPLORER_TABLE_NOT_VISIBLE".equals(invalid.getMessage())
                                || "CONNECTION_EXPLORER_SELECTION_INVALID".equals(invalid.getMessage()))) throw invalid;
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
        MYSQL, OCEANBASE, POSTGRESQL, OPENGAUSS, GAUSSDB, GAUSS_STANDALONE, ORACLE, SQLSERVER, KINGBASE, GBASE_8C, DM, IBM_DB2, GREENPLUM, CLOUDBERRY, SAP_HANA;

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
                case "MYSQL", "POLARDB", "MARIADB", "PERCONA_SERVER", "TIDB" -> MYSQL;
                case "OCEANBASE" -> OCEANBASE;
                case "POSTGRESQL" -> POSTGRESQL;
                case "OPENGAUSS" -> OPENGAUSS;
                case "GAUSSDB" -> GAUSSDB;
                case "KINGBASE" -> KINGBASE;
                case "GBASE_8C" -> GBASE_8C;
                case "DM" -> DM;
                case "IBM_DB2" -> IBM_DB2;
                case "GREENPLUM" -> GREENPLUM;
                case "CLOUDBERRY" -> CLOUDBERRY;
                case "SAP_HANA" -> SAP_HANA;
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

        Profile verify(Connection connection) throws SQLException {
            try {
                if (this == GAUSSDB) {
                    var identity = GaussTargetProfile.observe(connection, TargetProduct.GAUSSDB);
                    String topology = identity.get("topology");
                    if ("UNCONFIRMED".equals(topology))
                        throw new TaskService.Conflict("CONNECTION_EXPLORER_PROFILE_MISMATCH");
                    return "STANDALONE".equals(topology) ? GAUSS_STANDALONE : GAUSSDB;
                }
                if (this == OPENGAUSS) GaussTargetProfile.check(connection, TargetProduct.OPENGAUSS);
                if (vendorPg()) PgVendorCatalog.verify(connection, this == KINGBASE);
                if (this == DM) DmCatalog.verify(connection);
                if (this == IBM_DB2) Db2Catalog.verify(connection);
                if (this == GREENPLUM || this == CLOUDBERRY || this == SAP_HANA)
                    io.github.rivomesh.cdc.AnalyticalJdbcProfile.verify(connection, TargetProduct.valueOf(name()));
                if (this == OCEANBASE) OceanBaseProfile.check(connection);
                return this;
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
                case KINGBASE, GBASE_8C, DM, GAUSSDB, IBM_DB2, GREENPLUM, CLOUDBERRY, SAP_HANA -> false;
                default -> true;
            };
        }

        String catalog(Connection connection) throws SQLException {
            if (this == IBM_DB2) return Db2Catalog.currentDatabase(connection);
            String name;
            String sql = switch (this) {
                case ORACLE -> "SELECT SYS_CONTEXT('USERENV','CON_NAME') FROM dual";
                case DM -> "SELECT SYS_CONTEXT('USERENV','DB_NAME') FROM DUAL";
                case SQLSERVER -> "SELECT DB_NAME()";
                case SAP_HANA -> "SELECT DATABASE_NAME FROM SYS.M_DATABASE";
                case OPENGAUSS, GAUSSDB, GAUSS_STANDALONE, KINGBASE, GBASE_8C, GREENPLUM, CLOUDBERRY -> "SELECT pg_catalog.current_database()";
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
            if (this == IBM_DB2) return db2View(kind, scope);
            if (this == SAP_HANA) {
                String business = "IS_SYSTEM_TABLE='FALSE' AND IS_TEMPORARY='FALSE' AND IS_USER_DEFINED_TYPE='FALSE'"
                        + " AND TABLE_TYPE IN ('ROW', 'COLUMN')";
                if (kind == Kind.SCHEMA)
                    return new CatalogView("(SELECT DISTINCT SCHEMA_NAME FROM SYS.TABLES WHERE " + business + ") AS APP_SCHEMAS",
                            "SCHEMA_NAME", "NULL", "NULL", List.of(), List.of());
                if (kind == Kind.TABLE)
                    return new CatalogView("SYS.TABLES", "TABLE_NAME", "'TABLE'", "NULL",
                            List.of(match("SCHEMA_NAME"), business), List.of(scope.schema()));
                return new CatalogView("SYS.TABLE_COLUMNS", "COLUMN_NAME", "DATA_TYPE_NAME", "POSITION",
                        List.of(match("SCHEMA_NAME"), match("TABLE_NAME")), List.of(scope.schema(), scope.table()));
            }
            if (kind == Kind.CATALOG) {
                return new CatalogView("information_schema.schemata", "schema_name", "NULL", "NULL", List.of(), List.of());
            }
            if (kind == Kind.SCHEMA) {
                if (this == OPENGAUSS || this == GAUSSDB || this == GAUSS_STANDALONE || vendorPg()) {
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
            if (this == OPENGAUSS || this == GAUSS_STANDALONE || vendorPg()) filters.add("pg_catalog.has_schema_privilege(table_schema, 'USAGE')");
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
            if (preview && (this == POSTGRESQL || this == OPENGAUSS || this == GAUSS_STANDALONE))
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

        private CatalogView db2View(Kind kind, Scope scope) {
            if (kind == Kind.SCHEMA)
                return new CatalogView("SYSCAT.SCHEMATA", "SCHEMANAME", "NULL", "NULL",
                        List.of("SCHEMANAME NOT LIKE 'SYS%'", "SCHEMANAME NOT IN ('NULLID','SQLJ')"), List.of());
            if (kind == Kind.TABLE)
                return new CatalogView("SYSCAT.TABLES", "TABNAME",
                        "CASE TYPE WHEN 'V' THEN 'VIEW' WHEN 'S' THEN 'MATERIALIZED VIEW' ELSE 'TABLE' END",
                        "NULL", List.of(match("TABSCHEMA"), "TYPE IN ('T','V','S')"), List.of(scope.schema()));
            return new CatalogView("SYSCAT.COLUMNS", "COLNAME", "TYPENAME", "COLNO + 1",
                    List.of(match("TABSCHEMA"), match("TABNAME")), List.of(scope.schema(), scope.table()));
        }

        String binary(String expression) {
            return switch (this) {
                case MYSQL, OCEANBASE -> "CAST(" + expression + " AS BINARY)";
                case POSTGRESQL, OPENGAUSS, GAUSSDB, GAUSS_STANDALONE, KINGBASE, GBASE_8C, GREENPLUM, CLOUDBERRY -> "CAST(" + expression + " AS text) COLLATE \"C\"";
                case ORACLE -> "NLSSORT(" + expression + ", 'NLS_SORT=BINARY')";
                case SQLSERVER -> "CONVERT(varbinary(256), " + expression + ")";
                case DM, SAP_HANA -> expression;
                // Keep bound names textual in JCC before applying bytewise comparison.
                case IBM_DB2 -> ("?".equals(expression)
                        ? "CAST(CAST(? AS VARCHAR(128))" : "CAST(" + expression) + " AS VARCHAR(128) FOR BIT DATA)";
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
                case ORACLE, DM, IBM_DB2 -> " FETCH FIRST " + limit + " ROWS ONLY";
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
                case POSTGRESQL, OPENGAUSS, GAUSS_STANDALONE, KINGBASE, GBASE_8C -> POSTGRES_TEXT.contains(type)
                        ? "LEFT(CAST(" + field + " AS text), " + cap + ")" : "NULL";
                case ORACLE -> oracleProjection(type, field, cap);
                // The server can count UTF-16 units or full characters depending on the column collation.
                case SQLSERVER -> SQLSERVER_TEXT.contains(type)
                        ? "LEFT(CONVERT(nvarchar(max), " + field + "), " + (CELL_LIMIT * 2 + 1) + ")" : "NULL";
                case DM, GAUSSDB, IBM_DB2, GREENPLUM, CLOUDBERRY, SAP_HANA -> "NULL";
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
