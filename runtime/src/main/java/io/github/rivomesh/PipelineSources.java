package io.github.rivomesh;

import io.github.rivomesh.cdc.AnalyticalTargets;

import io.github.rivomesh.api.CatalogSnapshotProvider;
import io.github.rivomesh.api.DatabaseSourceProvider;
import io.github.rivomesh.cdc.CatalogSnapshots;
import io.github.rivomesh.cdc.DatabaseSources;
import io.github.rivomesh.cdc.StatefulTargets;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;
import java.util.List;
import io.github.rivomesh.cdc.BrokerMessageBindings;
import io.github.rivomesh.cdc.MessageConnectorV1;
import io.github.rivomesh.cdc.MessageSourceTasks;
import java.util.Arrays;

/** Entry point shared by execution, preflight and validation for a configured source protocol. */
public final class PipelineSources {
    private PipelineSources() {}

    static void validate(PipelineConfig config) {
        String type=config.effectiveSourceType();
        if (DatabaseSources.find(type) instanceof io.github.rivomesh.api.PublishedAppendFeed.Database)
            CatalogSnapshotSource.validateAnalyticalTargets(config, type);
        boolean mountedFiles = PipelineFileSnapshots.selected(config);
        boolean nativeSnapshot = PipelineNativeSnapshots.selected(config);
        boolean catalogSnapshot = CatalogSnapshotSource.selected(config);
        boolean databaseSource = DatabaseSourceProvider.KIND.equals(config.source.connectorKind);
        if (databaseSource) DatabaseSources.requireExternalSource(type);
        if (config.source.jdbc != null && !VendorJdbcSnapshotSource.supports(type) && !CatalogSnapshotSource.supports(type)
                && !DatabaseSourceV1.sharesJdbcOptions(type)
                && !legacyNativeAnalytical(type) && !StatefulTargets.supports(type) && !DatabaseSources.usesNativeSettings(type)
                && !mountedFiles && !nativeSnapshot && !catalogSnapshot && !databaseSource)
            throw new IllegalArgumentException("JDBC_OPTIONS_REQUIRE_VENDOR_SNAPSHOT_SOURCE");
        DatabaseSourceV1.validateOptions(config.source, type);
        config.source.validateLegacyNativeOptions(type);
        var message = MessageConnectorV1.source(type);
        for (String group : config.source.legacyMessageSources().keySet()) {
            if (message == null || !message.group().equals(group))
                throw new IllegalArgumentException(MessageConnectorV1.sourceGroup(group).optionsMismatchCode());
        }
        BrokerMessageBindings.validateSourceOptions(config.source, type);
        if (databaseSource) {
            if (config.source.message != null) throw new IllegalArgumentException("SOURCE_CONNECTOR_KIND_INVALID");
            DatabaseSources.validate(type, externalDatabaseSettings(config), config.maxTransactionRows);
            DatabaseSources.require(type).validateTask(TaskScopes.source(config));
            return;
        }
        if (MessageSourceTasks.usesProviderSettings(config.source, type)) {
            MessageSourceTasks.validate(config);
            return;
        }
        if (nativeSnapshot) {
            PipelineNativeSnapshots.validateSource(config);
            return;
        }
        if (mountedFiles) {
            PipelineFileSnapshots.validateSource(config);
            return;
        }
        if (config.source.connectorKind != null) {
            if (!CatalogSnapshotProvider.KIND.equals(config.source.connectorKind))
                throw new IllegalArgumentException("SOURCE_CONNECTOR_KIND_INVALID");
            CatalogSnapshotSource.validate(config);
            return;
        }
        var configured = DatabaseSourceV1.find(type);
        if (configured != null && configured.configures(type)) {
            Object settings = configuredSettings(config, configured);
            String start = DatabaseSources.validate(type, settings, config.maxTransactionRows);
            configured.normalize(config.source, start, DatabaseSources.normalizedOptions(type, settings));
            configured.validateTargets(config);
            DatabaseSources.require(type).validateTask(TaskScopes.source(config));
            return;
        }
        if (StatefulTargets.supports(type) || DatabaseSources.usesNativeSettings(type) || legacyNativeAnalytical(type)) {
            validateNativeDatabaseSource(config, type);
            return;
        }
        if (message != null) {
            MessageSourceTasks.validate(config);
            return;
        }
        if (CatalogSnapshots.hasCatalogProfile(type)) {
            CatalogSnapshotSource.validate(config);
            return;
        }
        if (BrokerMessageBindings.source(type)) {
            BrokerMessageBindings.validateSource(config);
            for (var target : config.targets) BrokerMessageBindings.validateRelayTarget(type, target);
            return;
        }
        if (VendorJdbcSnapshotSource.supports(type)) {
            VendorJdbcSnapshotSource.validate(config);
            return;
        }
        if (CatalogSnapshotSource.supports(type)) {
            CatalogSnapshotSource.validate(config);
            var compatible = config.compatibleCapture();
            if (compatible != null) config.compatibleCaptureSource(compatible);
            return;
        }
        if (DatabaseSources.legacyFlat(type)) {
            validateFlat(type, config.source, config.maxTransactionRows);
            return;
        }
        if (DatabaseSources.legacyTask(type)) {
            DatabaseSources.validate(type, legacyTaskSettings(config), config.maxTransactionRows);
            return;
        }
        throw new IllegalArgumentException("SOURCE_ADAPTER_UNAVAILABLE");
    }

    private static boolean legacyNativeAnalytical(String product) {
        return io.github.rivomesh.cdc.AnalyticalConnectionV1.known(product)
                && AnalyticalTargets.legacy(product);
    }

    private static void validateNativeDatabaseSource(PipelineConfig config, String type) {
        DatabaseSources.validate(type, nativeSettings(config), config.maxTransactionRows);
        DatabaseSources.require(type).validateTask(TaskScopes.source(config));
    }

    public static SourceAdapter open(PipelineConfig config,String generation)throws Exception {
        if (config.datasetRouting != null && config.datasetRouting.grouped()) {
            validateDatasetReaders(config);
            var readers = new java.util.TreeMap<String,io.github.rivomesh.cdc.routing.DatasetSources.Factory>();
            readers.put(config.source.clusterId, g -> openSingle(config,g));
            for (var member : config.datasetReaders) {
                readers.put(member.clusterId,g -> DatabaseSources.open(config.effectiveSourceType(),
                        flatSettings(config.effectiveSourceType(),member),context(config,g),member.captureRouteId));
            }
            return new io.github.rivomesh.cdc.routing.DatasetSources(config,readers,generation);
        }
        return openSingle(config,generation);
    }

    /** Managed readers share the same explicit database/table selection. SDK factories can select independently. */
    static void validateDatasetReaders(PipelineConfig config) {
        var route = config.datasetRouting;
        var product = config.effectiveSourceType();
        if (route == null || !route.grouped() || config.datasetReaders.isEmpty() || config.sourceTables.isEmpty()
                || !DatabaseSources.legacyFlat(product) || config.connectionBindings == null)
            throw new IllegalArgumentException("ROUTE_SOURCE_GROUP_REQUIRED");
        var ids = new java.util.HashSet<String>();
        ids.add(config.source.clusterId);
        var endpoints = new java.util.TreeSet<String>(String.CASE_INSENSITIVE_ORDER);
        config.source.endpoints().forEach(endpoint -> endpoints.add(endpoint.toString()));
        for (var member : config.datasetReaders) {
            var pin = config.connectionBindings.path("datasetSource_" + member.clusterId);
            if (!product.equals(member.type) || !ids.add(member.clusterId) || !"SOURCE".equals(pin.path("role").asText())
                    || !member.clusterId.equals(pin.path("id").textValue())
                    || !java.util.Objects.equals(member.captureRouteId,config.source.captureRouteId))
                throw new IllegalArgumentException("ROUTE_SOURCE_GROUP_REQUIRED");
            validateFlat(product,member,config.maxTransactionRows);
            for (var endpoint : member.endpoints())
                if (!endpoints.add(endpoint.toString()))
                    throw new IllegalArgumentException("ROUTE_DUPLICATE_SOURCE_ENDPOINT");
        }
        var expected = new java.util.HashSet<io.github.rivomesh.cdc.routing.LogicalDataset.SourceSelection>();
        for (String id : ids) config.sourceTables.forEach((db,tables) -> tables.forEach(name ->
                expected.add(new io.github.rivomesh.cdc.routing.LogicalDataset.SourceSelection(id,db,"",name))));
        if (!expected.equals(new java.util.HashSet<>(route.dataset().inputs())))
            throw new IllegalArgumentException("ROUTE_INPUT_SET_CHANGED");
    }

    private static SourceAdapter openSingle(PipelineConfig config,String generation) throws Exception {
        var source = openAdapter(config,generation);
        if (generation != null && source instanceof io.github.rivomesh.cdc.JournalBoundSource bound)
            bound.bindGeneration(generation);
        return source;
    }

    private static SourceAdapter openAdapter(PipelineConfig config,String generation)throws Exception {
        String type = config.effectiveSourceType();
        if (DatabaseSourceProvider.KIND.equals(config.source.connectorKind)) {
            DatabaseSources.requireExternalSource(type);
            return openDatabaseSource(config, generation, externalDatabaseSettings(config));
        }
        if (MessageSourceTasks.usesProviderSettings(config.source, type)) return MessageSourceTasks.open(config, generation);
        if (PipelineFileSnapshots.selected(config)) return PipelineFileSnapshots.openSource(config);
        if (PipelineNativeSnapshots.selected(config)) return PipelineNativeSnapshots.openSource(config);
        var configured = DatabaseSourceV1.find(type);
        if (configured != null && configured.configures(type))
            return openDatabaseSource(config, generation, configuredSettings(config, configured));
        if (StatefulTargets.supports(type) || DatabaseSources.usesNativeSettings(type) || legacyNativeAnalytical(type))
            return openDatabaseSource(config, generation, nativeSettings(config));
        if (MessageConnectorV1.source(type) != null) return MessageSourceTasks.open(config, generation);
        if (CatalogSnapshotSource.selected(config)) return CatalogSnapshotSource.openSnapshot(config);
        if (BrokerMessageBindings.source(type)) return BrokerMessageBindings.open(config, generation);
        if (VendorJdbcSnapshotSource.supports(type)) return VendorJdbcSnapshotSource.open(config);
        if (CatalogSnapshotSource.supports(type)) {
            var compatible = config.compatibleCapture();
            if (compatible == null) return CatalogSnapshotSource.openSnapshot(config);
            var flat = config.compatibleCaptureSource(compatible);
            return DatabaseSources.open(compatible.providerProduct(), flatSettings(compatible.providerProduct(), flat), context(config,generation));
        }
        if (DatabaseSources.legacyFlat(type))
            return openDatabaseSource(config, generation, flatSettings(type, config.source));
        if (DatabaseSources.legacyTask(type)) return openDatabaseSource(config, generation, legacyTaskSettings(config));
        throw new IllegalArgumentException("SOURCE_ADAPTER_UNAVAILABLE");
    }

    public static Object legacyTaskSettings(PipelineConfig config) {
        String product = config.effectiveSourceType();
        var profile = DatabaseSourceV1.find(product);
        var options = profile == null ? Model.JSON.createObjectNode() : profile.options(config.source);
        var capture = config.historicalCapture();
        var task = new DatabaseSourceProvider.LegacyTask.Options(context(config, null), config.pollIntervalMillis,
                config.onlySnapshots(), PipelineConfig.fullHistoricalCapture(capture), config.jdbcHistoricalStart(capture),
                () -> io.github.rivomesh.cdc.SourceSchemaWorkflows.supports(config),
                PipelineEngine::sourceErrorCode, failure -> FailureDiagnostics.sqlState(Sql.sqlCause(failure)));
        return DatabaseSources.legacyTaskSettings(product, Model.JSON.valueToTree(config.source), options, task);
    }

    static Object flatSettings(String product, Config.Source source) {
        return DatabaseSources.flatSettings(product, Model.JSON.valueToTree(source), JdbcConnections.sourceAccess(), Sql::retryable);
    }

    static void validateFlat(String product, Config.Source source, int maxTransactionRows) {
        DatabaseSources.validate(product, flatSettings(product, source), maxTransactionRows);
    }

    static io.github.rivomesh.api.FrozenSource openFrozen(PipelineConfig config, io.github.rivomesh.api.SourcePosition position,
                                                        long maximumMillis) throws Exception {
        String product = config.effectiveSourceType();
        if (!DatabaseSources.legacyFlat(product))
            throw new IllegalArgumentException("UNIQUE_RESTORE_SOURCE_PROFILE_UNSUPPORTED");
        return DatabaseSources.openFrozen(product, flatSettings(product, config.source), position, maximumMillis);
    }

    static void checkSnapshotReads(SourceAdapter source, List<TableSchema> tables) throws Exception {
        for (var table : tables) try (var scan = source.snapshot(table)) { scan.next(1); }
    }

    private static DatabaseSourceProvider.NativeSettings nativeSettings(PipelineConfig config) {
        var source = config.source;
        boolean noPeerNodes = source.nodes != null && source.nodes.isEmpty();
        boolean singlePrimary = noPeerNodes && Arrays.asList("AUTO", "SINGLE").contains(source.topology);
        return new DatabaseSourceProvider.NativeSettings(source.clusterId, source.jdbc == null ? null : source.jdbc.url,
                source.username, source.password, source.expectedVersion, singlePrimary, !config.onlySnapshots(),
                config.databases, config.sourceTables, noPeerNodes, source.topology,
                source.healthCheckMillis, config.pollIntervalMillis);
    }

    private static SourceAdapter openDatabaseSource(PipelineConfig config, String generation, Object settings) throws Exception {
        var source = DatabaseSources.open(config.effectiveSourceType(), settings, context(config, generation),config.source.captureRouteId);
        if (PipelineFileSnapshots.requiresRelationalSource(config) && !source.hasRelationalSnapshot()) {
            try (source) { throw new IllegalStateException("SNAPSHOT_FILE_SOURCE_ADAPTER_INVALID"); }
        }
        return source;
    }

    static DatabaseSourceProvider.Context context(PipelineConfig config, String generation) {
        return new DatabaseSourceProvider.Context(config.pipelineId, generation, config.maxTransactionRows,
                config.databases, config.sourceTables, JdbcConnections.sourceAccess(), config.source::resolveVariables,
                !config.targets.isEmpty() && config.targets.stream().allMatch(t -> t!=null && config.effectiveSourceType().equals(t.productId())));
    }

    static Object configuredSettings(PipelineConfig config, DatabaseSourceV1.Profile profile) {
        return DatabaseSources.configuredSettings(config.effectiveSourceType(), nativeSettings(config),
                config.source.database, profile.options(config.source));
    }

    static Object externalDatabaseSettings(PipelineConfig config) {
        String product = config.effectiveSourceType();
        return DatabaseSources.externalConfigured(product)
                ? DatabaseSources.configuredSettings(product, nativeSettings(config), config.source.database,
                        Model.JSON.createObjectNode())
                : nativeSettings(config);
    }
}
