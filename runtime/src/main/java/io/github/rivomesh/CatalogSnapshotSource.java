package io.github.rivomesh;

import io.github.rivomesh.api.CatalogSnapshotProvider;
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
            return profile.open(settings, config.journal.namespace);
        }
        var provider = CatalogSnapshots.require(type);
        var adapter = provider.open(settings, config.journal.namespace);
        if (adapter == null || !type.equals(adapter.type()) || !adapter.hasRelationalSnapshot()) {
            try (adapter) { throw new IllegalStateException("CATALOG_SOURCE_ADAPTER_INVALID"); }
        }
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
        if (!config.onlySnapshots() && config.compatibleCapture() == null)
            throw new IllegalArgumentException("CATALOG_SOURCE_SNAPSHOT_ONLY");
        var compatible = DatabaseSources.compatibleSnapshot(productId);
        if (compatible != null) compatible.requireInstalled();
        if (config.databases.stream().anyMatch(db -> DatabaseSources.reservedV1Catalog(db)
                || compatible != null && compatible.reservedDatabase(db)))
            throw new IllegalArgumentException("CATALOG_SOURCE_SCOPE_UNAVAILABLE");
        if (product.materialized() && config.targets.stream().anyMatch(target -> target != null && target.product != null && (target.product.materialized() || target.product.messaging())))
            throw new IllegalArgumentException("CATALOG_ANALYTICAL_SOURCE_TARGET_UNSUPPORTED");
        if (CatalogSnapshots.external(productId)) source.connectorKind = CatalogSnapshotProvider.KIND;
    }

    static Connection open(PipelineConfig config) throws SQLException {
        var source = config.source;
        var profile = DatabaseSources.compatibleSnapshot(config.effectiveSourceType());
        if (profile == null) throw new IllegalStateException("SOURCE_ADAPTER_UNAVAILABLE");
        return profile.openInspection(NativeSnapshots.login(source.jdbc.url, source.username, source.password));
    }
}
