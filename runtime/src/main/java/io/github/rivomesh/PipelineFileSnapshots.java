package io.github.rivomesh;

import io.github.rivomesh.api.SnapshotFileProvider;
import io.github.rivomesh.cdc.JdbcSink;
import io.github.rivomesh.cdc.PublicationStore;
import io.github.rivomesh.cdc.SinkAdapter;
import io.github.rivomesh.cdc.SnapshotFiles;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.cdc.TargetProduct;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** Binds the full-snapshot engine to a mounted file provider. */
final class PipelineFileSnapshots {
    private PipelineFileSnapshots() {}

    static boolean selected(PipelineConfig config) {
        return SnapshotFileProvider.KIND.equals(config.source.connectorKind)
                || SnapshotFiles.find(config.effectiveSourceType()) != null;
    }

    static void validateSource(PipelineConfig config) {
        var entry = SnapshotFiles.require(config.effectiveSourceType());
        var source = config.source;
        String namespace = entry.profile().namespace();
        if (source.connectorKind != null && !SnapshotFileProvider.KIND.equals(source.connectorKind)
                || source.jdbc == null || supplied(source.username) || supplied(source.password)
                || source.clusterId == null || !source.clusterId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                || source.nodes == null || !source.nodes.isEmpty()
                || source.topology == null || !Set.of("AUTO", "SINGLE").contains(source.topology))
            throw new IllegalArgumentException("SNAPSHOT_FILE_SOURCE_CONFIGURATION_INVALID");
        if (!List.of(namespace).equals(config.databases) || !config.sourceTables.containsKey(namespace))
            throw new IllegalArgumentException("SNAPSHOT_FILE_SOURCE_SELECTION_REQUIRED");
        if (!config.onlySnapshots() || config.targets.stream().anyMatch(target -> target == null
                || !"POSTGRESQL".equals(target.productId()) || target.reuseBusinessStructure()))
            throw new IllegalArgumentException("SNAPSHOT_FILE_POSTGRESQL_SNAPSHOT_REQUIRED");
        validateJournal(config);
        entry.provider().validateConnection(source.jdbc.url);
        entry.provider().validateSource(sourceSettings(config, namespace));
        source.connectorKind = SnapshotFileProvider.KIND;
    }

    static void validateTarget(PipelineConfig config, PipelineConfig.Target target) {
        var entry = SnapshotFiles.require(target.productId());
        if (target.connectorKind != null && !SnapshotFileProvider.KIND.equals(target.connectorKind)
                || target.connectorOptions != null || supplied(target.username) || supplied(target.password)
                || target.messaging != null || target.reuseBusinessStructure() || target.explicitTablesOnly
                || target.tableRoutes == null || !target.tableRoutes.isEmpty()
                || target.mappings == null || target.mappings.size() != 1
                || !JdbcSink.DEFAULT_METADATA_NAMESPACE.equals(target.metadataSchema)
                || target.uniquePolicy != JdbcSink.UniquePolicy.DOWNGRADE_BUSINESS)
            throw new IllegalArgumentException("SNAPSHOT_FILE_TARGET_CONFIGURATION_INVALID");
        if (!"POSTGRESQL".equals(config.effectiveSourceType())
                || target.effectiveSyncMode() != PipelineConfig.SyncMode.SNAPSHOT_ONLY)
            throw new IllegalArgumentException("SNAPSHOT_FILE_POSTGRESQL_SNAPSHOT_REQUIRED");
        validateJournal(config);
        entry.provider().validateConnection(target.url);
        entry.provider().validateSink(target.fileSettings(null));
        target.connectorKind = SnapshotFileProvider.KIND;
    }

    private static boolean supplied(String value) { return value != null && !value.isEmpty(); }

    private static void validateJournal(PipelineConfig config) {
        var journal = config.journal;
        if (journal.managedWriter || journal.splitStoreHandoff || journal.replicateLocalJournal
                || "EXTERNAL".equals(journal.mode) && journal.product != TargetProduct.POSTGRESQL)
            throw new IllegalArgumentException("SNAPSHOT_FILE_JOURNAL_PROFILE_UNSUPPORTED");
    }

    private static SnapshotFileProvider.SourceSettings sourceSettings(PipelineConfig config, String namespace) {
        return new SnapshotFileProvider.SourceSettings(config.source.jdbc.url, config.source.clusterId,
                config.sourceTables.get(namespace));
    }

    static SourceAdapter openSource(PipelineConfig config) throws Exception {
        var entry = SnapshotFiles.require(config.effectiveSourceType());
        var source = entry.provider().openSource(sourceSettings(config, entry.profile().namespace()));
        if (source == null || !entry.profile().product().equals(source.type()) || !source.hasRelationalSnapshot()) {
            try (source) { throw new IllegalStateException("SNAPSHOT_FILE_SOURCE_ADAPTER_INVALID"); }
        }
        return source;
    }

    static SinkAdapter openTarget(PipelineConfig.Target target, String fingerprint, PublicationStore store) throws Exception {
        var sink = SnapshotFiles.require(target.productId()).provider().openSink(target.fileSettings(fingerprint), store);
        if (sink == null || !target.id.equals(sink.id()) || sink.consistency() != SinkAdapter.Consistency.BATCH_PUBLICATION) {
            try (sink) { throw new IllegalStateException("SNAPSHOT_FILE_TARGET_ADAPTER_INVALID"); }
        }
        return sink;
    }

    static void checkSource(SourceAdapter source, List<TableSchema> tables) throws Exception {
        for (var table : tables) try (var scan = source.snapshot(table)) { scan.next(1); }
    }

    static String checkTarget(PipelineConfig.Target target, List<TableSchema> tables) throws Exception {
        var provider = SnapshotFiles.require(target.productId()).provider();
        var settings = target.fileSettings(null);
        var names = new HashSet<String>();
        for (var table : tables) {
            if (!target.includes(table)) continue;
            provider.validateTable(settings, table);
            if (!names.add(provider.outputName(settings, table)))
                throw new IllegalArgumentException("SNAPSHOT_FILE_TARGET_MAPPING_COLLISION");
        }
        return provider.probe(target.url, SnapshotFileProvider.Role.SINK);
    }
}
