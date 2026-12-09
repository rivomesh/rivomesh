package io.github.rivomesh;

import io.github.rivomesh.api.ConnectorCapability.Role;
import io.github.rivomesh.api.NativeSnapshotProvider;
import io.github.rivomesh.cdc.JdbcSink;
import io.github.rivomesh.cdc.NativeSnapshots;
import io.github.rivomesh.cdc.PublicationStore;
import io.github.rivomesh.cdc.SinkAdapter;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.util.List;
import java.util.Set;

/** Admission and binding of the native snapshot contracts to the existing snapshot engine. */
final class PipelineNativeSnapshots {
    private PipelineNativeSnapshots() {}

    static boolean selected(PipelineConfig config) {
        return NativeSnapshotProvider.KIND.equals(config.source.connectorKind)
                || NativeSnapshots.supports(config.effectiveSourceType());
    }

    static void validateSource(PipelineConfig config) {
        var provider = NativeSnapshots.require(config.effectiveSourceType());
        var source = config.source;
        String errorPrefix = provider.profile().errorPrefix();
        if (source.connectorKind != null && !NativeSnapshotProvider.KIND.equals(source.connectorKind))
            throw new IllegalArgumentException("SOURCE_CONNECTOR_KIND_INVALID");
        if (source.jdbc == null || source.clusterId == null || !source.clusterId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                || source.nodes == null || !source.nodes.isEmpty()
                || source.topology == null || !Set.of("AUTO", "SINGLE").contains(source.topology))
            throw new IllegalArgumentException(errorPrefix + "_SOURCE_CONFIGURATION_INVALID");
        provider.validateSource(sourceSettings(config));
        provider.validateEndpoint(source.jdbc.url);
        String peer = NativeSnapshots.peerProduct(config.effectiveSourceType(), Role.SOURCE);
        if (!config.onlySnapshots() || config.targets.stream().anyMatch(target -> target == null
                || !peer.equals(target.productId()) || target.reuseBusinessStructure()))
            throw new IllegalArgumentException(provider.sourceAdmissionError() == null
                    ? errorPrefix + NativeSnapshots.sourceAdmissionSuffix(peer) : provider.sourceAdmissionError());
        if (!NativeSnapshots.legacy(config.effectiveSourceType())) source.connectorKind = NativeSnapshotProvider.KIND;
    }

    static void validateTarget(PipelineConfig config, PipelineConfig.Target target) {
        var provider = NativeSnapshots.require(target.productId());
        if (target.connectorKind != null && !NativeSnapshotProvider.KIND.equals(target.connectorKind))
            throw new IllegalArgumentException("TARGET_CONNECTOR_KIND_INVALID");
        String peer = NativeSnapshots.peerProduct(target.productId(), Role.SINK);
        if (peer == null) throw new IllegalArgumentException("NATIVE_SNAPSHOT_TARGET_UNSUPPORTED");
        if (!peer.equals(config.effectiveSourceType())
                || target.effectiveSyncMode() != PipelineConfig.SyncMode.SNAPSHOT_ONLY
                || target.uniquePolicy != JdbcSink.UniquePolicy.DOWNGRADE_BUSINESS || target.reuseBusinessStructure()
                || target.explicitTablesOnly || target.tableRoutes != null && !target.tableRoutes.isEmpty()
                || config.journal.managedWriter || config.journal.splitStoreHandoff || config.journal.replicateLocalJournal)
            throw new IllegalArgumentException(provider.profile().errorPrefix() + "_TARGET_SNAPSHOT_ONLY");
        provider.validateSink(target.nativeSettings(null));
        provider.validateEndpoint(target.url);
        if (!NativeSnapshots.legacy(target.productId())) target.connectorKind = NativeSnapshotProvider.KIND;
    }

    private static NativeSnapshotProvider.SourceSettings sourceSettings(PipelineConfig config) {
        var source = config.source;
        return new NativeSnapshotProvider.SourceSettings(NativeSnapshots.login(source.jdbc.url, source.username, source.password),
                source.clusterId, source.expectedVersion, config.databases, config.sourceTables);
    }

    static SourceAdapter openSource(PipelineConfig config) throws Exception {
        var provider = NativeSnapshots.require(config.effectiveSourceType());
        var source = provider.openSource(sourceSettings(config));
        if (source == null || !provider.profile().product().equals(source.type()) || !source.hasRelationalSnapshot()) {
            try (source) { throw new IllegalStateException("NATIVE_SNAPSHOT_SOURCE_ADAPTER_INVALID"); }
        }
        return source;
    }

    static SinkAdapter openTarget(PipelineConfig.Target target, String fingerprint, PublicationStore store) throws Exception {
        var sink = NativeSnapshots.require(target.productId()).openSink(target.nativeSettings(fingerprint), store);
        if (sink == null || !target.id.equals(sink.id()) || sink.consistency() != SinkAdapter.Consistency.BATCH_PUBLICATION) {
            try (sink) { throw new IllegalStateException("NATIVE_SNAPSHOT_TARGET_ADAPTER_INVALID"); }
        }
        return sink;
    }

    static String checkTarget(PipelineConfig.Target target, List<TableSchema> tables) throws Exception {
        return NativeSnapshots.require(target.productId()).checkTarget(target.nativeSettings(null), tables);
    }
}
