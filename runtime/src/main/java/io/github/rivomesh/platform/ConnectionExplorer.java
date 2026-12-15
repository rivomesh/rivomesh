package io.github.rivomesh.platform;

import io.github.rivomesh.cdc.AnalyticalTargets;
import io.github.rivomesh.cdc.AnalyticalConnectionV1;

import io.github.rivomesh.api.JdbcWorkspaceProvider;
import io.github.rivomesh.PgWorkspaceCatalog;
import io.github.rivomesh.cdc.JdbcUrlProtocols;

import io.github.rivomesh.cdc.SnapshotFiles;
import io.github.rivomesh.cdc.StatefulTargets;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.AnalyticalCatalog;
import io.github.rivomesh.api.AnalyticalTargetProvider;
import io.github.rivomesh.api.NativeSnapshotProvider;
import io.github.rivomesh.api.MessageSourceProvider;
import io.github.rivomesh.cdc.JdbcEndpointProfiles;
import io.github.rivomesh.api.JdbcEndpointProfile.Purpose;
import io.github.rivomesh.cdc.NativeSnapshots;
import io.github.rivomesh.cdc.MessageConnectorV1;
import io.github.rivomesh.cdc.MessageSourceTasks;
import io.github.rivomesh.cdc.MessageSources;
import io.github.rivomesh.cdc.BrokerMessageBindings;
import io.github.rivomesh.cdc.CatalogSnapshots;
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
    private static final String OMITTED = "[value omitted]";

    enum Kind { CATALOG, SCHEMA, TABLE, COLUMN, STREAM, TOPIC }

    /** The signed cross-node catalog request has no row-preview operation or JDBC address. */
    record BrowseSelection(String catalog, String schema, String table, String after, int limit,
                           @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                           ConnectionCatalog.Format format,
                           @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                           Boolean businessOnly) {
        BrowseSelection(String catalog, String schema, String table, String after, int limit) {
            this(catalog, schema, table, after, limit, null, null);
        }

        BrowseSelection(String catalog, String schema, String table, String after, int limit, ConnectionCatalog.Format format) {
            this(catalog, schema, table, after, limit, format, null);
        }
        void validate() {
            if (!identifier(catalog) || !identifier(schema) || !identifier(table) || !identifier(after)
                    || limit < 1 || limit > PAGE_LIMIT
                    || format != null && (table == null || catalog == null || after != null || limit != 1 || businessOnly != null))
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
    private final ManagedFiles managedFiles;
    @FunctionalInterface
    interface MessageResourceReader {
        List<String> browse(MessageSourceProvider provider, MessageSourceProvider.Login login,
                            MessageSourceProvider.ResourcePage page) throws Exception;
    }

    private final MessageResourceReader messageResources;
    private final MessageResourceCatalog.Connector topicConnector;
    private final ThreadPoolExecutor reads = new ThreadPoolExecutor(0, 2, 15, TimeUnit.SECONDS,
            new SynchronousQueue<>(), job -> {
                Thread thread = new Thread(job, "rivomesh-connection-explorer");
                thread.setDaemon(true);
                return thread;
            });

    ConnectionExplorer() {
        this((ManagedFiles) null);
    }

    ConnectionExplorer(ManagedFiles managedFiles) {
        this(definition -> ManagedJdbcTrust.open(managedFiles, definition.product(), workspaceDriver(definition.product()),
                definition.endpoint(), definition.username().isEmpty() ? null : definition.username(), definition.credential(),
                timeoutProperties(definition.product())), MessageSourceProvider::browse,
                MessageResourceCatalog::listDestination, managedFiles);
    }

    private static String workspaceDriver(String product) {
        var workspace = JdbcWorkspaces.find(product);
        return workspace == null ? PipelineConfig.driver(TargetProduct.fromName(product), product) : workspace.driver();
    }

    ConnectionExplorer(Connector connector) {
        this(connector, MessageSourceProvider::browse);
    }

    ConnectionExplorer(Connector connector, MessageResourceReader messageResources) {
        this(connector, messageResources, MessageResourceCatalog::listDestination);
    }

    ConnectionExplorer(Connector connector, MessageResourceReader messageResources,
                       MessageResourceCatalog.Connector topicConnector) {
        this(connector, messageResources, topicConnector, null);
    }

    private ConnectionExplorer(Connector connector, MessageResourceReader messageResources,
                               MessageResourceCatalog.Connector topicConnector, ManagedFiles managedFiles) {
        this.managedFiles = managedFiles;
        this.connector = connector;
        this.messageResources = messageResources;
        this.topicConnector = topicConnector;
    }

    static boolean supports(String product) {
        return MountedFileWorkspace.supports(product) || io.github.rivomesh.cdc.JdbcTargets.external(product) || NativeSnapshotWorkspace.available(product) || NativeDataWorkspace.externalSource(product) || StatefulTargets.catalogCapability(product) != null || EndpointJdbcCatalog.supports(product) || BrokerMessageBindings.catalogBrowse(product) != null || MessageConnectorV1.source(product) != null
                || MessageSources.external(product) || CatalogSnapshots.hasCatalogProfile(product)
                || AnalyticalTargets.catalog(product) != null || JdbcWorkspaces.nativeBrowse(product) || Profile.find(product) != null;
    }

    static boolean previewSupported(String product) {
        Profile profile = Profile.find(product);
        var bound = JdbcWorkspaces.boundRead(product);
        return bound != null ? bound.advertisesPreview()
                : profile != null && !Set.of(Profile.PG_MPP, Profile.BOUND_JDBC).contains(profile);
    }

    static String capability(String product) {
        if (io.github.rivomesh.cdc.JdbcTargets.external(product))
            return io.github.rivomesh.cdc.JdbcTargets.find(product).problem() == null ? "LOCAL_JDBC" : "UNAVAILABLE";
        var messageCatalog = BrokerMessageBindings.catalogBrowse(product);
        if (messageCatalog != null) return messageCatalog.capability();
        if (MessageSources.external(product))
            return InstalledProductRoles.problem(product, "SOURCE") == null ? "LOCAL_MESSAGE_SOURCE" : "UNAVAILABLE";
        var message = MessageConnectorV1.source(product);
        if (message != null) return InstalledProductRoles.problem(product, "SOURCE") == null ? message.catalogCapability() : "UNAVAILABLE";
        var catalog = CatalogSnapshots.connectionProfile(product);
        if (catalog != null) return CatalogSnapshots.find(product) == null ? "UNAVAILABLE" : catalog.browseProfile();
        if (NativeDataWorkspace.externalSource(product))
            return InstalledProductRoles.problem(product, "SOURCE") == null ? "LOCAL_DATABASE_SOURCE" : "UNAVAILABLE";
        String dataCatalog = StatefulTargets.catalogCapability(product);
        if (dataCatalog != null) return dataCatalog;
        if (NativeSnapshots.supports(product)) {
            if (!NativeSnapshotWorkspace.available(product)) return "UNAVAILABLE";
            return NativeSnapshots.legacy(product) ? "LOCAL_" + product : "LOCAL_NATIVE_SNAPSHOT";
        }
        if (MountedFileWorkspace.supports(product)) return SnapshotFiles.explorerCapability(product);
        if (AnalyticalConnectionV1.known(product) && InstalledProductRoles.problem(product, "SQL") != null)
            return "UNAVAILABLE";
        var analytical = AnalyticalTargets.catalog(product);
        if (analytical != null) return analytical.catalogCapability();
        var workspace = JdbcWorkspaces.find(product);
        if (workspace != null && workspace.catalogCapability() != null) return workspace.catalogCapability();
        var nativeRelation = JdbcRelationProviders.catalogCapability(product);
        if (nativeRelation != null) return nativeRelation;
        return supports(product) ? "LOCAL_JDBC" : "UNAVAILABLE";
    }

    static int observationTimeoutMillis() { return QUERY_SECONDS * 1000; }

    static Map<String, String> timeoutProperties(String product) {
        var workspace = JdbcWorkspaces.catalogDialect(product);
        if (workspace != null) return Map.copyOf(workspace.observationProperties(observationTimeoutMillis()));
        String seconds = Integer.toString(QUERY_SECONDS);
        if (JdbcWorkspaces.compatiblePg(product))
            return Map.of("loginTimeout", seconds, "connectTimeout", seconds, "socketTimeout", seconds);
        var catalog = CatalogSnapshots.connectionProfile(product);
        var review = catalog == null ? JdbcConnectionReviews.find(product)
                : JdbcConnectionReviews.forCatalog(catalog.endpointPrefix());
        if (review != null && review.multiCatalogDialect() != null)
            return review.multiCatalogDialect().observationProperties(observationTimeoutMillis());
        if (RelationalConnections.clusterCatalog(product)
                || AnalyticalConnectionV1.uses(product, AnalyticalConnectionV1.Transport.PG_MPP))
            return Map.of("loginTimeout", seconds, "connectTimeout", seconds, "socketTimeout", seconds);
        var protocol = catalog == null ? null : JdbcUrlProtocols.find(catalog.endpointPrefix());
        return protocol == null ? Map.of() : protocol.observationProperties(observationTimeoutMillis());
    }

    Page browse(ConnectionRegistry.Definition definition, String executor, String catalog, String schema, String table,
                String after, int limit) {
        return browse(definition, executor, new BrowseSelection(catalog, schema, table, after, limit), null);
    }

    private Page browse(ConnectionRegistry.Definition definition, String executor, BrowseSelection scopeSelection,
                        ConnectionRegistry.Role role) {
        String catalog = scopeSelection.catalog(), schema = scopeSelection.schema(), table = scopeSelection.table();
        String after = scopeSelection.after();
        int limit = scopeSelection.limit();
        requireManagedCatalogPath(definition);
        if (io.github.rivomesh.cdc.JdbcTargets.external(definition.product())
                && Profile.find(definition.product()) == null && !JdbcWorkspaces.nativeBrowse(definition.product())) {
            if (role != null && role != ConnectionRegistry.Role.SINK)
                throw new TaskService.Conflict("CONNECTION_EXPLORER_PROFILE_UNAVAILABLE");
            scopeSelection.validate();
            if (table != null || schema != null && catalog == null) throw invalid();
            var provider = io.github.rivomesh.cdc.JdbcTargets.require(definition.product()).provider();
            var tableCatalog = provider.tableCatalog();
            if (schema != null && tableCatalog == null)
                throw new TaskService.Conflict("CONNECTION_EXPLORER_PROFILE_UNAVAILABLE");
            return execute(() -> {
                try (var connection = ConnectionRegistry.openJdbcTarget(definition)) {
                    connection.setReadOnly(true);
                    String database = provider.inspect(connection).name();
                    if (catalog == null) {
                        var items = after == null || database.compareTo(after) > 0
                                ? List.of(new Item(database, null, null)) : List.<Item>of();
                        return page(definition, executor, Kind.CATALOG, items, limit);
                    }
                    if (!database.equals(catalog)) throw invalid();
                    if (schema != null) {
                        var selection = new io.github.rivomesh.api.JdbcTableCatalog.Page(schema, after, limit + 1, List.of(), List.of());
                        var tables = tableCatalog.tables(connection, selection).stream()
                                .map(name -> new Item(name, "TABLE", null)).toList();
                        return page(definition, executor, Kind.TABLE, tables, limit);
                    }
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
        if (NativeSnapshots.supports(definition.product())) {
            var selection = new BrowseSelection(catalog, schema, table, after, limit);
            selection.validate();
            var provider = NativeSnapshots.require(definition.product());
            if (schema != null || table != null && !provider.catalogColumns()) throw invalid();
            Kind kind = catalog == null ? Kind.CATALOG : table == null ? Kind.TABLE : Kind.COLUMN;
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
        if (StatefulTargets.catalogCapability(definition.product()) != null
                || NativeDataWorkspace.externalSource(definition.product())) {
            var selection = new BrowseSelection(catalog, schema, table, after, limit);
            selection.validate();
            if (schema != null || table != null) throw invalid();
            Kind kind = catalog == null ? Kind.CATALOG : Kind.TABLE;
            return execute(() -> page(definition, executor, kind, NativeDataWorkspace.collectionCatalog(definition, selection), limit));
        }
        if (EndpointJdbcCatalog.supports(definition.product())) {
            var selection = new BrowseSelection(catalog, schema, table, after, limit);
            selection.validate();
            if (table != null || schema != null && catalog == null) throw invalid();
            Kind kind = catalog == null ? Kind.CATALOG : schema == null ? Kind.SCHEMA : Kind.TABLE;
            return execute(() -> page(definition, executor, kind, EndpointJdbcCatalog.browse(definition, selection, kind), limit));
        }
        if (JdbcWorkspaces.nativeBrowse(definition.product())) {
            var selection = new BrowseSelection(catalog, schema, table, after, limit);
            Kind kind = nativeBrowseKind(selection);
            return execute(() -> nativeCatalog(definition, (connection, workspace) ->
                    page(definition, executor, kind, analyticalItems(workspace.catalogBrowser().browse(connection,
                            new NativeSnapshotProvider.CatalogSelection(catalog, schema, table, after, limit + 1))), limit)));
        }
        var analyticalProvider = AnalyticalTargets.catalog(definition.product());
        if (analyticalProvider != null) {
            var selection = new BrowseSelection(catalog, schema, table, after, limit);
            selection.validate();
            Kind kind = catalog == null ? Kind.CATALOG : table == null ? Kind.TABLE : Kind.COLUMN;
            return execute(() -> {
                var page = analyticalProvider.browseCatalog(catalogLogin(definition),
                        new NativeSnapshotProvider.CatalogSelection(catalog, schema, table, after, limit));
                return new Page(definition.revision(), executor, Instant.now().toString(), kind,
                        analyticalItems(page.items()), page.next());
            });
        }
        if (CatalogSnapshots.hasCatalogProfile(definition.product())) {
            var selection = new BrowseSelection(catalog, schema, table, after, limit);
            selection.validate();
            if (schema != null || table != null && catalog == null) throw invalid();
            Kind kind = catalog == null ? Kind.CATALOG : table == null ? Kind.TABLE : Kind.COLUMN;
            return execute(() -> page(definition, executor, kind, analyticalItems(CatalogSnapshots.require(definition.product()).browse(
                    catalogLogin(definition),
                    new NativeSnapshotProvider.CatalogSelection(catalog, schema, table, after, limit),
                    AnalyticalCatalog.Kind.valueOf(kind.name()), timeoutProperties(definition.product()))), limit));
        }
        var legacyMessage = MessageConnectorV1.source(definition.product());
        boolean externalMessage = MessageSources.external(definition.product());
        if (externalMessage || legacyMessage != null && legacyMessage.pagedCatalog()) {
            if (externalMessage && role != null && role != ConnectionRegistry.Role.SOURCE)
                throw new TaskService.Conflict("CONNECTION_EXPLORER_PROFILE_UNAVAILABLE");
            String problem = InstalledProductRoles.problem(definition.product(), "SOURCE");
            if (problem != null) throw new TaskService.Conflict(problem);
            var provider = MessageSources.require(definition.product());
            if (catalog != null || schema != null || table != null || limit < 1 || limit > PAGE_LIMIT
                    || after != null && !provider.validResourceName(after)) throw invalid();
            var selection = new MessageSourceProvider.ResourcePage(after, limit + 1);
            return execute(() -> {
                if (externalMessage && role != null) definition.roleSettings(role);
                var items = messageResources.browse(provider, ConnectionRegistry.messageLogin(definition), selection).stream()
                        .map(name -> new Item(name, null, null)).toList();
                return page(definition, executor, Kind.STREAM, items, limit);
            });
        }
        var topicCatalog = BrokerMessageBindings.catalogBrowse(definition.product());
        if (topicCatalog != null) {
            if (catalog != null || schema != null || table != null || limit < 1 || limit > PAGE_LIMIT
                    || after != null && !topicCatalog.validName(after)) throw invalid();
            return execute(() -> page(definition, executor, Kind.TOPIC,
                    MessageResourceCatalog.browse(definition, topicConnector, topicCatalog, role, after, limit + 1), limit));
        }
        if (legacyMessage != null) {
            if (role != ConnectionRegistry.Role.SOURCE) throw new TaskService.Conflict("CONNECTION_EXPLORER_PROFILE_UNAVAILABLE");
            if (catalog != null || schema != null || table != null || limit < 1 || limit > PAGE_LIMIT
                    || after != null && !after.matches(legacyMessage.resourceName())) throw invalid();
            return execute(() -> {
                definition.roleSettings(role);
                var streams = MessageSourceTasks.listStreams(ConnectionRegistry.v1StreamSource(definition));
                if (streams.size() > legacyMessage.maxResources())
                    throw new TaskService.Conflict("CONNECTION_EXPLORER_NAMESPACE_TOO_LARGE");
                var items = streams.stream().filter(name -> name != null && name.matches(legacyMessage.resourceName())).distinct().sorted()
                        .filter(name -> after == null || name.compareTo(after) > 0).limit(limit + 1L)
                        .map(name -> new Item(name, null, null)).toList();
                return page(definition, executor, Kind.STREAM, items, limit);
            });
        }
        Profile profile = Profile.require(definition.product());
        Scope scope = Scope.validate(profile, definition.product(), catalog, schema, table);
        Kind kind = scope.kind(profile);
        if (limit < 1 || limit > PAGE_LIMIT || !profile.identifier(definition.product(), after)) throw invalid();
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
            if (!profileForNode.multipleCatalogs() && kind == Kind.CATALOG) {
                String current = profileForNode.catalog(connection, definition.product());
                items = after == null || current.compareTo(after) > 0 ? List.of(new Item(current, null, null)) : List.of();
            } else {
                profileForNode.requireCatalog(connection, definition.product(), scope.catalog());
                var view = catalogView(profileForNode, definition.product(), kind, scope, false);
                if (Boolean.TRUE.equals(scopeSelection.businessOnly()) && kind == Kind.SCHEMA
                        && RelationalConnections.clusterCatalog(definition.product()))
                    view = businessSchemas(view, RelationalConnections.catalog(definition.product()));
                items = items(connection, profileForNode, definition.product(), view, null, position, limit + 1);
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
            return browse(definition, executor, selection, role);
        requireManagedCatalogPath(definition);
        if (!ConnectionCatalog.supports(definition.product()))
            throw new TaskService.Conflict("CONNECTION_CATALOG_RELATION_UNAVAILABLE");
        if (JdbcWorkspaces.nativeBrowse(definition.product())) {
            nativeBrowseKind(selection);
            return execute(() -> nativeCatalog(definition, (connection, workspace) ->
                    relationPage(definition, executor, ConnectionCatalog.nativeRelation(workspace.relationReader().read(
                            connection, selection.catalog(), selection.schema(), selection.table(), null,
                            selection.format() == ConnectionCatalog.Format.PORTABLE), selection.format()))));
        }
        var analyticalProvider = AnalyticalTargets.catalog(definition.product());
        if (analyticalProvider != null) {
            return execute(() -> relationPage(definition, executor, analyticalRelation(analyticalProvider.describeCatalog(
                    catalogLogin(definition), new NativeSnapshotProvider.CatalogSelection(selection.catalog(), selection.schema(),
                            selection.table(), selection.after(), selection.limit()),
                    selection.format() == ConnectionCatalog.Format.PORTABLE), selection.format())));
        }
        if (CatalogSnapshots.relationMetadata(definition.product())) {
            if (selection.schema() != null) throw invalid();
            return execute(() -> relationPage(definition, executor, analyticalRelation(
                    CatalogSnapshots.require(definition.product()).relation(catalogLogin(definition),
                            new NativeSnapshotProvider.CatalogSelection(selection.catalog(), selection.schema(), selection.table(),
                                    selection.after(), selection.limit()), selection.format() == ConnectionCatalog.Format.PORTABLE),
                    selection.format())));
        }
        Profile profile = Profile.require(definition.product());
        Scope scope = Scope.validate(profile, definition.product(), selection.catalog(), selection.schema(), selection.table());
        return execute(definition, profile, (connection, profileForNode) -> {
            profileForNode.requireCatalog(connection, definition.product(), scope.catalog());
            var relations = items(connection, profileForNode, definition.product(), catalogView(profileForNode, definition.product(), Kind.TABLE, scope, false), scope.table(), null, 1);
            if (relations.isEmpty()) throw new IllegalArgumentException("CONNECTION_EXPLORER_TABLE_NOT_VISIBLE");
            ConnectionCatalog.Relation relation;
            try {
                relation = ConnectionCatalog.read(connection, definition.product(), scope.catalog(), scope.schema(),
                        scope.table(), relations.getFirst().type(), selection.format(), profileForNode == Profile.PG_CLUSTER_STANDALONE);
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

    private static void requireManagedCatalogPath(ConnectionRegistry.Definition definition) {
        String product = definition.product();
        if (!JdbcConnections.hasManagedCaReference(definition.endpoint())) return;
        if (NativeSnapshots.supports(product) || EndpointJdbcCatalog.supports(product)
                || StatefulTargets.catalogCapability(product) != null || NativeDataWorkspace.externalSource(product)
                || !JdbcWorkspaces.nativeBrowse(product) && (AnalyticalTargets.catalog(product) != null
                        || CatalogSnapshots.hasCatalogProfile(product)
                        || io.github.rivomesh.cdc.JdbcTargets.external(product) && Profile.find(product) == null))
            throw new TaskService.Conflict("CONNECTION_MANAGED_CA_PATH_UNSUPPORTED");
    }

    private static Kind nativeBrowseKind(BrowseSelection selection) {
        selection.validate();
        if (selection.catalog() == null && selection.schema() != null
                || selection.table() != null && selection.schema() == null) throw invalid();
        return selection.catalog() == null ? Kind.CATALOG : selection.schema() == null ? Kind.SCHEMA
                : selection.table() == null ? Kind.TABLE : Kind.COLUMN;
    }

    @FunctionalInterface
    private interface NativeCatalogRead<T> {
        T run(Connection connection, JdbcWorkspaceProvider workspace) throws SQLException;
    }

    private <T> T nativeCatalog(ConnectionRegistry.Definition definition, NativeCatalogRead<T> read) {
        var workspace = JdbcWorkspaces.require(definition.product());
        try (var connection = ManagedJdbcTrust.open(managedFiles, definition.product(), workspace.driver(),
                definition.endpoint(), definition.username(), definition.credential(), workspace.catalogConnectionProperties())) {
            workspace.inspect(connection);
            return read.run(connection, workspace);
        } catch (SQLException failure) {
            if (failure instanceof JdbcConnections.DriverFailure)
                throw new TaskService.Conflict("CONNECTION_EXPLORER_DRIVER_UNAVAILABLE");
            String code = workspace.catalogFailure(failure);
            throw new TaskService.Conflict(code == null ? "CONNECTION_EXPLORER_QUERY_FAILED" : code);
        }
    }

    private static Page relationPage(ConnectionRegistry.Definition definition, String executor,
                                     ConnectionCatalog.Relation relation) {
        var page = new Page(definition.revision(), executor, Instant.now().toString(), Kind.TABLE,
                List.of(), null, relation);
        if (io.github.rivomesh.cdc.Codec.encode(page).getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 48 * 1024)
            throw new TaskService.Conflict("CONNECTION_EXPLORER_RESPONSE_TOO_LARGE");
        return page;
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
        requireManagedCatalogPath(definition);
        if (MessageConnectorV1.source(definition.product()) != null
                || BrokerMessageBindings.catalogBrowse(definition.product()) != null || AnalyticalTargets.catalog(definition.product()) != null
                || CatalogSnapshots.relationMetadata(definition.product())
                || JdbcWorkspaces.nativeBrowse(definition.product()))
            throw new TaskService.Conflict("CONNECTION_EXPLORER_PREVIEW_UNAVAILABLE");
        Profile profile = Profile.require(definition.product());
        Scope scope = Scope.validate(profile, definition.product(), catalog, schema, table);
        if (scope.kind(profile) != Kind.COLUMN || limit < 1 || limit > ROW_LIMIT) throw invalid();
        return execute(definition, profile, (connection, profileForNode) -> {
            if (profileForNode == Profile.PG_DISTRIBUTED_CATALOG)
                throw new TaskService.Conflict("CONNECTION_EXPLORER_PREVIEW_UNAVAILABLE");
            profileForNode.requireCatalog(connection, definition.product(), scope.catalog());
            var matches = items(connection, profileForNode, definition.product(), catalogView(profileForNode, definition.product(), Kind.TABLE, scope, false), table, null, 1);
            if (matches.isEmpty())
                throw new IllegalArgumentException("CONNECTION_EXPLORER_TABLE_NOT_VISIBLE");
            var workspace = JdbcWorkspaces.catalogDialect(definition.product());
            if (!(workspace == null ? profileForNode.canPreview(definition.product(), matches.getFirst())
                    : workspace.canPreview(matches.getFirst().type())))
                throw new TaskService.Conflict("CONNECTION_EXPLORER_PREVIEW_UNAVAILABLE");
            var columns = items(connection, profileForNode, definition.product(), catalogView(profileForNode, definition.product(), Kind.COLUMN, scope, true), null, null, COLUMN_LIMIT + 1);
            if (columns.isEmpty()) throw new TaskService.Conflict("CONNECTION_EXPLORER_PREVIEW_UNAVAILABLE");
            return previewRows(connection, profileForNode, definition.product(), workspace, definition.revision(), executor, scope, columns, limit);
        });
    }

    private static Preview previewRows(Connection connection, Profile profile, String product, JdbcWorkspaceProvider.CatalogDialect workspace,
                                       String revision, String executor,
                                       Scope scope, List<Item> columns, int limit) throws SQLException {
        var selected = columns.stream().limit(COLUMN_LIMIT).toList();
        var expressions = selected.stream().map(column -> workspace == null ? profile.projection(product, column)
                : workspace.previewValue(profile.quote(product, column.name()), column.type(), CELL_LIMIT + 1)).toList();
        if (profile.multipleCatalogs() && JdbcConnectionReviews.find(product).requiresPreviewableColumn(product)
                && expressions.stream().allMatch("NULL"::equals))
            throw new TaskService.Conflict("CONNECTION_EXPLORER_PREVIEW_UNAVAILABLE");
        var projections = new ArrayList<String>();
        for (int i = 0; i < expressions.size(); i++) projections.add(expressions.get(i) + " AS preview_" + i);
        String owner = profile.multipleCatalogs() ? scope.catalog() : scope.schema();
        String sql = profile.select(product, limit + 1) + String.join(", ", projections) + " FROM " + profile.quote(product, owner) + "."
                + profile.quote(product, scope.table()) + profile.limit(product, limit + 1);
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
                    connection.setNetworkTimeout(Runnable::run, profile.networkTimeoutMillis(definition.product()));
                } catch (SQLFeatureNotSupportedException unsupported) {
                    // Per-statement and request deadlines also apply.
                }
                Profile profileForNode = profile.verify(connection, definition.product());
                String catalogReadOnly = profileForNode.multipleCatalogs()
                        ? JdbcConnectionReviews.find(definition.product()).catalogReadOnlyTransaction(connection, definition.product()) : null;
                var bound = JdbcWorkspaces.boundRead(definition.product());
                if (bound != null && bound.autoCommit()) return read.run(connection, profileForNode);
                connection.setAutoCommit(false);
                String readOnly = profileForNode.multipleCatalogs() ? catalogReadOnly
                        : profileForNode.readOnlyTransaction(definition.product());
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
                throw new TaskService.Conflict(errorCode(definition.product(), failure));
            }
        });
    }

    static NativeSnapshotProvider.Login catalogLogin(ConnectionRegistry.Definition definition) {
        return NativeSnapshots.login(definition.endpoint(), definition.username(), definition.credential());
    }

    static AnalyticalTargetProvider.Login analyticalLogin(ConnectionRegistry.Definition definition) {
        return new AnalyticalTargetProvider.Login(definition.endpoint(), definition.username(), definition.credential());
    }

    private static List<Item> analyticalItems(List<AnalyticalCatalog.Item> items) {
        return items.stream().map(item -> new Item(item.name(), item.type(), item.position())).toList();
    }

    private static ConnectionCatalog.Relation analyticalRelation(AnalyticalCatalog.Relation relation,
                                                                  ConnectionCatalog.Format format) {
        return ConnectionCatalog.nativeRelation(new JdbcWorkspaceProvider.RelationDetail(null,
                format == ConnectionCatalog.Format.PORTABLE ? "public" : null, relation), format);
    }

    private <T> T execute(Callable<T> read) {
        try {
            var attempt = reads.submit(() -> WorkerJdbcTrust.withFiles(managedFiles, read));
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
                if (failure.getCause() instanceof MessageSourceProvider.CatalogFailure conflict)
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

    private static String errorCode(String product, SQLException failure) {
        if (failure instanceof JdbcConnections.DriverFailure) return "CONNECTION_EXPLORER_DRIVER_UNAVAILABLE";
        var workspace = JdbcWorkspaces.find(product);
        String productFailure = workspace == null ? null : workspace.catalogFailure(failure);
        if (productFailure != null) return productFailure;
        String state = failure.getSQLState();
        var review = JdbcConnectionReviews.find(product);
        String catalogFailure = review == null ? null : review.catalogFailure(product, failure);
        if (catalogFailure != null) return catalogFailure;
        if (failure instanceof SQLTimeoutException || "57014".equals(state) || "HYT00".equals(state) || "HYT01".equals(state)
                || review != null && review.catalogTimedOut(failure))
            return "CONNECTION_EXPLORER_TIMEOUT";
        if (state != null && state.startsWith("28"))
            return "CONNECTION_EXPLORER_AUTHENTICATION_REJECTED";
        if ("42501".equals(state) || review != null && review.catalogAccessDenied(failure))
            return "CONNECTION_EXPLORER_FORBIDDEN";
        if (state != null && state.startsWith("08")) return "CONNECTION_EXPLORER_NETWORK_UNAVAILABLE";
        return "CONNECTION_EXPLORER_QUERY_FAILED";
    }

    private static CatalogView businessSchemas(CatalogView view, RelationalConnections.ClusterCatalog catalog) {
        var names = catalog.hiddenSchemas().stream().sorted().toList();
        var filters = new ArrayList<>(view.filters());
        String lower = "pg_catalog.lower(" + view.name() + "::text)";
        filters.add(lower + " NOT IN (" + String.join(",", java.util.Collections.nCopies(names.size(), "?")) + ")");
        filters.add("pg_catalog.left(" + lower + ", 8) <> 'pg_temp_'");
        filters.add("pg_catalog.left(" + lower + ", 14) <> 'pg_toast_temp_'");
        var parameters = new ArrayList<>(view.parameters());
        parameters.addAll(names);
        return new CatalogView(view.source(), view.name(), view.type(), view.position(), filters, parameters);
    }

    private static List<Item> items(Connection connection, Profile profile, String product, CatalogView view, String exact,
                                    Object after, int limit) throws SQLException {
        var workspace = JdbcWorkspaces.catalogDialect(product);
        java.util.function.UnaryOperator<String> ordering = workspace == null ? expression -> profile.binary(product, expression) : workspace::orderedName;
        boolean columns = !view.position().equals("NULL");
        String order = columns ? view.position() : ordering.apply(view.name());
        var filters = new ArrayList<>(view.filters());
        var parameters = new ArrayList<Object>(view.parameters());
        if (exact != null) {
            filters.add(order + " = " + ordering.apply("?"));
            parameters.add(exact);
        }
        if (after != null) {
            filters.add(order + " > " + (columns ? "?" : ordering.apply("?")));
            parameters.add(after);
        }
        String sql = profile.select(product, limit) + view.name() + " AS explorer_name, " + view.type() + " AS explorer_type, "
                + view.position() + " AS explorer_position FROM " + view.source()
                + (filters.isEmpty() ? "" : " WHERE " + String.join(" AND ", filters))
                + " ORDER BY " + order + profile.limit(product, limit);
        var items = new ArrayList<Item>();
        try (var query = statement(connection, sql, limit)) {
            for (int i = 0; i < parameters.size(); i++) {
                Object parameter = parameters.get(i);
                var execution = catalogExecution(product);
                if (execution != null && execution.nationalStringParameters() && parameter instanceof String name)
                    query.setNString(i + 1, name);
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

    private static JdbcWorkspaceProvider.CatalogExecution catalogExecution(String product) {
        var provider = JdbcWorkspaces.find(product);
        return provider == null ? null : provider.catalogExecution(QUERY_SECONDS);
    }

    private static CatalogView catalogView(Profile profile, String product, Kind kind, Scope scope, boolean preview) {
        var provider = JdbcWorkspaces.find(product);
        if (provider != null && (kind == Kind.SCHEMA || kind == Kind.TABLE || kind == Kind.COLUMN)) {
            var query = provider.catalogQuery(JdbcWorkspaceProvider.ObjectKind.valueOf(kind.name()),
                    scope.schema(), scope.table(), preview);
            if (query != null)
                return new CatalogView(query.source(), query.name(), query.type(), query.position(),
                        query.predicates(), query.parameters());
        }
        return profile.view(product, kind, scope, preview);
    }

    private record CatalogView(String source, String name, String type, String position, List<String> filters,
                               List<String> parameters) {}

    private record Scope(String catalog, String schema, String table) {
        static Scope validate(Profile profile, String product, String catalog, String schema, String table) {
            if (!profile.identifier(product, catalog) || !profile.identifier(product, schema) || !profile.identifier(product, table)
                    || catalog == null && (schema != null || table != null)
                    || (profile.multipleCatalogs() ? schema != null : table != null && schema == null)) throw invalid();
            return new Scope(catalog, schema, table);
        }

        Kind kind(Profile profile) {
            if (catalog == null) return Kind.CATALOG;
            if (table != null) return Kind.COLUMN;
            return schema == null && !profile.multipleCatalogs() ? Kind.SCHEMA : Kind.TABLE;
        }
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("CONNECTION_EXPLORER_SELECTION_INVALID");
    }

    private enum Profile {
        MULTI_CATALOG, PG_WIRE, PG_CLUSTER_CATALOG, PG_DISTRIBUTED_CATALOG, PG_CLUSTER_STANDALONE, COMPATIBLE_PG, PG_MPP, BOUND_JDBC;

        static Profile find(String product) {
            if (JdbcWorkspaces.pgProtocol(product)) return PG_WIRE;
            if (JdbcWorkspaces.compatiblePg(product) && JdbcWorkspaces.find(product) != null) return COMPATIBLE_PG;
            if (JdbcWorkspaces.boundRead(product) != null || JdbcWorkspaces.boundCatalog(product)
                    && JdbcWorkspaces.find(product) != null) return BOUND_JDBC;
            if (AnalyticalConnectionV1.uses(product, AnalyticalConnectionV1.Transport.PG_MPP)) return PG_MPP;
            var review = JdbcConnectionReviews.find(product);
            if (review != null && review.multiCatalogDialect() != null) return MULTI_CATALOG;
            var cluster = RelationalConnections.catalog(product);
            return cluster == null ? null : cluster.reportsTopology() ? PG_DISTRIBUTED_CATALOG : PG_CLUSTER_CATALOG;
        }

        static Profile require(String product) {
            Profile profile = find(product);
            if (profile == null && JdbcWorkspaces.legacy(product) && JdbcWorkspaces.find(product) == null)
                throw new TaskService.Conflict("JDBC_WORKSPACE_PROVIDER_NOT_INSTALLED");
            if (profile == null) throw new TaskService.Conflict("CONNECTION_EXPLORER_UNAVAILABLE");
            return profile;
        }

        Profile verify(Connection connection, String product) throws SQLException {
            try {
                if (this == PG_DISTRIBUTED_CATALOG) {
                    var identity = JdbcEndpointProfiles.require(product).inspect(connection, Purpose.OBSERVE);
                    String topology = identity.get("topology");
                    if ("UNCONFIRMED".equals(topology))
                        throw new TaskService.Conflict("CONNECTION_EXPLORER_PROFILE_MISMATCH");
                    return "STANDALONE".equals(topology) ? PG_CLUSTER_STANDALONE : PG_DISTRIBUTED_CATALOG;
                }
                if (this == PG_CLUSTER_CATALOG) JdbcEndpointProfiles.require(product).inspect(connection, Purpose.CATALOG);
                if (this == COMPATIBLE_PG) JdbcWorkspaces.require(product).inspect(connection);
                if (this == BOUND_JDBC && catalogExecution(product) == null) JdbcWorkspaces.inspect(product, connection);
                if (this == PG_MPP)
                    io.github.rivomesh.cdc.AnalyticalJdbcProfile.verify(connection, product);
                if (multipleCatalogs()) JdbcConnectionReviews.find(product).verifyCatalog(connection, product);
                return this;
            } catch (IllegalArgumentException | IllegalStateException mismatch) {
                throw new TaskService.Conflict("CONNECTION_EXPLORER_PROFILE_MISMATCH");
            }
        }

        boolean multipleCatalogs() {
            return this == MULTI_CATALOG;
        }

        boolean vendorPg() {
            return this == COMPATIBLE_PG;
        }

        boolean canPreview(String product, Item table) {
            return switch (this) {
                case MULTI_CATALOG -> JdbcConnectionReviews.find(product).canPreviewCatalogTable(product, table.type());
                case COMPATIBLE_PG, PG_DISTRIBUTED_CATALOG, PG_MPP, BOUND_JDBC -> false;
                default -> true;
            };
        }

        String catalog(Connection connection, String product) throws SQLException {
            String name;
            String sql = switch (this) {
                case BOUND_JDBC -> JdbcWorkspaces.require(product).currentDatabaseSql();
                case PG_CLUSTER_CATALOG, PG_DISTRIBUTED_CATALOG, PG_CLUSTER_STANDALONE, COMPATIBLE_PG, PG_MPP -> "SELECT pg_catalog.current_database()";
                default -> null;
            };
            if (JdbcWorkspaces.boundRead(product) != null) {
                name = JdbcWorkspaces.require(product).readCurrentCatalog(connection);
            } else if (sql != null) {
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

        void requireCatalog(Connection connection, String product, String selected) throws SQLException {
            if (!multipleCatalogs() && !catalog(connection, product).equals(selected))
                throw new TaskService.Conflict("CONNECTION_EXPLORER_SCOPE_NOT_VISIBLE");
        }

        CatalogView view(String product, Kind kind, Scope scope, boolean preview) {
            if (this == BOUND_JDBC) throw new TaskService.Conflict("CONNECTION_EXPLORER_PROFILE_MISMATCH");
            if (kind == Kind.CATALOG) {
                return new CatalogView("information_schema.schemata", "schema_name", "NULL", "NULL", List.of(), List.of());
            }
            if (kind == Kind.SCHEMA) {
                if (this == PG_CLUSTER_CATALOG || this == PG_DISTRIBUTED_CATALOG || this == PG_CLUSTER_STANDALONE || vendorPg()) {
                    // The information_schema view requires owner-role membership, even for schemas granting USAGE.
                    return new CatalogView("pg_catalog.pg_namespace", "nspname", "NULL", "NULL", List.of(
                            "pg_catalog.has_schema_privilege(oid, 'USAGE')", "NOT pg_catalog.pg_is_other_temp_schema(oid)"), List.of());
                }
                return new CatalogView("information_schema.schemata", "schema_name", "NULL", "NULL", List.of(), List.of());
            }
            if (this == PG_DISTRIBUTED_CATALOG) {
                var query = JdbcRelationProviders.distributedCatalog(product, JdbcWorkspaceProvider.ObjectKind.valueOf(kind.name()),
                        scope.schema(), scope.table());
                if (query == null) throw new TaskService.Conflict("CONNECTION_EXPLORER_PROFILE_MISMATCH");
                return new CatalogView(query.source(), query.name(), query.type(), query.position(),
                        query.predicates(), query.parameters());
            }
            String selected = multipleCatalogs() ? scope.catalog() : scope.schema();
            var filters = new ArrayList<>(List.of(match(product, "table_schema")));
            if (this == PG_CLUSTER_CATALOG || this == PG_CLUSTER_STANDALONE || vendorPg()) filters.add("pg_catalog.has_schema_privilege(table_schema, 'USAGE')");
            if (kind == Kind.TABLE) {
                return new CatalogView("information_schema.tables", "table_name", "table_type", "NULL", filters, List.of(selected));
            }
            filters.add(match(product, "table_name"));
            if (preview && multipleCatalogs())
                filters.addAll(JdbcConnectionReviews.find(product).catalogPreviewFilters(product));
            if (preview && (this == PG_WIRE || this == PG_CLUSTER_CATALOG || this == PG_CLUSTER_STANDALONE))
                filters.add("pg_catalog.has_column_privilege(pg_catalog.format('%I.%I', table_schema, table_name), column_name, 'SELECT')");
            return new CatalogView("information_schema.columns", "column_name",
                    "data_type", "ordinal_position", filters, List.of(selected, scope.table()));
        }

        String binary(String product, String expression) {
            return switch (this) {
                case MULTI_CATALOG -> JdbcConnectionReviews.find(product).multiCatalogDialect().orderedName(expression);
                case PG_WIRE, PG_CLUSTER_CATALOG, PG_DISTRIBUTED_CATALOG, PG_CLUSTER_STANDALONE, COMPATIBLE_PG, PG_MPP -> PgWorkspaceCatalog.INSTANCE.orderedName(expression);
                case BOUND_JDBC -> expression;
            };
        }

        String match(String product, String expression) {
            return binary(product, expression) + " = " + binary(product, "?");
        }

        boolean identifier(String product, String value) {
            var bound = JdbcWorkspaces.boundRead(product);
            int maximum = bound != null ? bound.identifierLength() : 256;
            return value == null || !value.isEmpty() && value.length() <= maximum
                    && value.indexOf('\0') < 0;
        }

        String select(String product, int limit) {
            var execution = catalogExecution(product);
            return execution != null && execution.topLimit() ? "SELECT TOP (" + limit + ") " : "SELECT ";
        }

        String limit(String product, int limit) {
            var execution = catalogExecution(product);
            if (execution != null && execution.topLimit()) return "";
            if (JdbcWorkspaces.boundRead(product) != null) return " FETCH FIRST " + limit + " ROWS ONLY";
            return " LIMIT " + limit;
        }

        String readOnlyTransaction(String product) {
            var execution = catalogExecution(product);
            if (execution != null) return execution.readOnlyTransaction();
            return "SET TRANSACTION READ ONLY";
        }

        int networkTimeoutMillis(String product) {
            var execution = catalogExecution(product);
            return execution == null ? QUERY_SECONDS * 1000 : execution.networkTimeoutMillis();
        }

        String quote(String product, String name) {
            var execution = catalogExecution(product);
            if (execution != null && execution.bracketIdentifiers()) return "[" + name.replace("]", "]]") + "]";
            if (multipleCatalogs()) return JdbcConnectionReviews.find(product).catalogQuote(name);
            return "\"" + name.replace("\"", "\"\"") + "\"";
        }

        String projection(String product, Item column) {
            String field = quote(product, column.name());
            String type = column.type();
            if (type == null) return "NULL";
            int cap = CELL_LIMIT + 1;
            return switch (this) {
                case MULTI_CATALOG -> JdbcConnectionReviews.find(product).multiCatalogDialect().previewValue(field, type, cap);
                case PG_WIRE, PG_CLUSTER_CATALOG, PG_CLUSTER_STANDALONE, COMPATIBLE_PG -> PgWorkspaceCatalog.INSTANCE.previewValue(field, type, cap);
                case PG_DISTRIBUTED_CATALOG, PG_MPP, BOUND_JDBC -> "NULL";
            };
        }

    }

    @Override public void close() {
        reads.shutdownNow();
    }
}
