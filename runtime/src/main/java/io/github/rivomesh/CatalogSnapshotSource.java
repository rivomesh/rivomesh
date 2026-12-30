package io.github.rivomesh;

import io.github.rivomesh.api.CatalogSnapshotProvider;
import io.github.rivomesh.api.PublishedAppendFeed;
import io.github.rivomesh.api.NativeSnapshotProvider.SourceSettings;
import io.github.rivomesh.cdc.CatalogSnapshots;
import io.github.rivomesh.cdc.DatabaseSources;
import io.github.rivomesh.cdc.NativeSnapshots;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TargetProduct;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Set;

/** Binds catalog snapshot adapters to an existing task configuration. */
final class CatalogSnapshotSource {
    private CatalogSnapshotSource() {}

    static SourceAdapter openSnapshot(PipelineConfig config) throws Exception {
        String type = config.effectiveSourceType();
        var source = config.source;
        var settings = new SourceSettings(NativeSnapshots.login(source.jdbc.url, source.username, source.password),
                source.clusterId, source.expectedVersion, config.databases, config.sourceTables);
        if (!selected(config)) {
            var profile = DatabaseSources.compatibleSnapshot(type);
            if (profile == null) throw new IllegalStateException("SOURCE_ADAPTER_UNAVAILABLE");
            if (source.captureRouteId != null)
                return profile.openCapture(source.captureRouteId,new io.github.rivomesh.api.CaptureProvider.Context(
                        settings,config.journal.namespace,config.maxTransactionRows));
            return config.onlySnapshots() ? profile.open(settings, config.journal.namespace)
                    : profile.openChanges(settings,config.journal.namespace,config.maxTransactionRows);
        }
        var provider = CatalogSnapshots.require(type);
        if (source.captureRouteId != null) {
            return provider.openCapture(source.captureRouteId, new io.github.rivomesh.api.CaptureProvider.Context(
                    settings, config.journal.namespace, config.maxTransactionRows));
        }
        var adapter = provider.open(settings, config.journal.namespace);
        if (adapter == null || !type.equals(adapter.type()) || !adapter.hasRelationalSnapshot()) {
            try (adapter) { throw new IllegalStateException("CATALOG_SOURCE_ADAPTER_INVALID"); }
        }
        var feed=PublishedAppendFeed.find(type);
        if(!config.onlySnapshots()&&config.compatibleCapture()==null&&feed!=null)
            return feed.attach(adapter,source.jdbc.url,source.username,source.password,source.clusterId,config.maxTransactionRows);
        return adapter;
    }

    static boolean supportsLegacyJdbc(String type) {
        return DatabaseSources.compatibleSnapshot(type) != null;
    }

    static boolean supports(String type) { return supportsLegacyJdbc(type) || CatalogSnapshots.hasCatalogProfile(type); }

    static boolean selected(PipelineConfig config) {
        return CatalogSnapshotProvider.KIND.equals(config.source.connectorKind)
                || CatalogSnapshots.hasCatalogProfile(config.effectiveSourceType());
    }

    static void validate(PipelineConfig config) {
        var source = config.source;
        String productId = config.effectiveSourceType();
        if (CatalogSnapshotProvider.KIND.equals(source.connectorKind)) {
            CatalogSnapshots.require(productId);
            if (!CatalogSnapshots.external(productId))
                throw new IllegalArgumentException("SOURCE_CONNECTOR_KIND_INVALID");
        }
        boolean provided = CatalogSnapshots.hasCatalogProfile(productId);
        var product = provided ? TargetProduct.PROVIDED_CATALOG : TargetProduct.fromName(productId);
        if (provided) CatalogSnapshots.require(productId);
        if (source.jdbc == null || source.jdbc.url == null || source.username == null || source.username.isBlank()
                || source.clusterId == null || !source.clusterId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                || source.nodes == null || !source.nodes.isEmpty() || !Set.of("AUTO", "SINGLE").contains(source.topology))
            throw new IllegalArgumentException("CATALOG_SOURCE_CONFIGURATION_INVALID");
        if (provided) {
            CatalogSnapshots.validateSourceEndpoint(productId, source.jdbc.url);
        } else PipelineConfig.url(product, source.jdbc.url);
        var compatible = DatabaseSources.compatibleSnapshot(productId);
        if (!config.onlySnapshots() && config.compatibleCapture() == null) {
            if (PublishedAppendFeed.find(productId)!=null)
                PublishedAppendFeed.validate(config.databases,config.sourceTables);
            else if (compatible==null || compatible.changeProtocol()==null)
                throw new IllegalArgumentException("CATALOG_SOURCE_SNAPSHOT_ONLY");
            if (config.databases.size()!=1 || config.sourceTables.size()!=1
                    || config.sourceTables.values().iterator().next().size()!=1)
                throw new IllegalArgumentException("CATALOG_CHANGE_TABLE_REQUIRED");
        }
        if (compatible != null) compatible.requireInstalled();
        if (config.databases.stream().anyMatch(db -> DatabaseSources.reservedV1Catalog(db)
                || compatible != null && compatible.reservedDatabase(db)))
            throw new IllegalArgumentException("CATALOG_SOURCE_SCOPE_UNAVAILABLE");
        if (product.materialized()) validateAnalyticalTargets(config, productId);
        if (CatalogSnapshots.external(productId)) source.connectorKind = CatalogSnapshotProvider.KIND;
    }

    static void validateAnalyticalTargets(PipelineConfig config, String productId) {
        var feed = PublishedAppendFeed.find(productId);
        for (var target : config.targets) {
            if (target == null || target.product == null) continue;
            if (target.product.messaging() || target.product.materialized()
                    && !(feed != null && feed.supportsSameProductApply()
                    && PublishedAppendFeed.ROUTE.equals(config.source.captureRouteId)
                    && productId.equals(target.productId())
                    && target.effectiveSyncMode() == PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL))
                throw new IllegalArgumentException("CATALOG_ANALYTICAL_SOURCE_TARGET_UNSUPPORTED");
            if (target.product.materialized() && target.mappings != null
                    && (config.databases.contains(target.metadataSchema)
                    || target.mappings.values().stream().anyMatch(config.databases::contains)))
                throw new IllegalArgumentException("SOURCE_JOURNAL_OR_TARGET_FEEDBACK_LOOP");
        }
    }

    static Connection open(PipelineConfig config) throws SQLException {
        var source = config.source;
        var profile = DatabaseSources.compatibleSnapshot(config.effectiveSourceType());
        if (profile == null) throw new IllegalStateException("SOURCE_ADAPTER_UNAVAILABLE");
        return profile.openInspection(NativeSnapshots.login(source.jdbc.url, source.username, source.password));
    }
}
