package io.github.rivomesh.platform;

import io.github.rivomesh.cdc.AnalyticalTargets;
import io.github.rivomesh.DatabaseSourceV1;
import io.github.rivomesh.cdc.AnalyticalConnectionV1;
import io.github.rivomesh.cdc.AnalyticalJdbcProfile;
import io.github.rivomesh.cdc.BrokerMessageBindings;
import io.github.rivomesh.cdc.CatalogSnapshots;
import io.github.rivomesh.cdc.DatabaseSources;
import io.github.rivomesh.cdc.DataWorkspaces;
import io.github.rivomesh.cdc.JdbcTargets;
import io.github.rivomesh.cdc.JdbcVendorProfiles;
import io.github.rivomesh.cdc.JournalStores;
import io.github.rivomesh.cdc.MessageConnectors;
import io.github.rivomesh.cdc.MessageConnectorV1;
import io.github.rivomesh.cdc.MessageSources;
import io.github.rivomesh.cdc.NativeSnapshots;
import io.github.rivomesh.cdc.SnapshotFiles;
import io.github.rivomesh.cdc.StatefulTargets;
import io.github.rivomesh.api.SnapshotFileProvider;

final class InstalledProductRoles {
    private InstalledProductRoles() {}

    static Object catalogProvider(String product, String role, boolean nativeSnapshot) {
        if (nativeSnapshot) {
            var provider = NativeSnapshots.find(product);
            return provider != null && NativeSnapshotWorkspace.available(product)
                    && (!"SINK".equals(role) || provider.supportsSink()) ? provider : null;
        }
        var file = SnapshotFiles.find(product);
        if (file != null && ("SOURCE".equals(role) || "SINK".equals(role))) {
            if (file.problem() != null) return null;
            var peers = file.provider().snapshotPeers(SnapshotFileProvider.Role.valueOf(role));
            return peers == null || !peers.isEmpty() ? file.provider() : null;
        }
        return switch (role) {
            case "SOURCE" -> sourceProvider(product);
            case "SINK" -> targetProvider(product);
            case "JOURNAL" -> JournalStores.find(product);
            default -> null;
        };
    }

    private static Object sourceProvider(String product) {
        var direct = firstProvider(MessageSources.find(product), DatabaseSources.find(product),
                CatalogSnapshots.find(product));
        if (direct != null) return direct;
        if (AnalyticalConnectionV1.uses(product, AnalyticalConnectionV1.Transport.PG_MPP))
            return AnalyticalJdbcProfile.mpp(product);
        // Compatible products share the installed source implementation, independently of the sink.
        return DatabaseSources.compatibleSnapshot(product);
    }

    private static Object targetProvider(String product) {
        var message = MessageConnectors.find(product);
        if (message != null) return message.problem() == null ? message.provider() : null;
        var analytical = AnalyticalTargets.find(product);
        if (analytical != null) return analytical.problem() == null ? analytical.provider() : null;
        var jdbc = JdbcTargets.find(product);
        if (jdbc != null) return jdbc.problem() == null ? jdbc.provider() : null;
        if (JdbcVendorProfiles.legacy(product)) return JdbcVendorProfiles.find(product);
        if (AnalyticalConnectionV1.uses(product, AnalyticalConnectionV1.Transport.PG_MPP))
            return AnalyticalJdbcProfile.require(product);
        var legacy = JdbcTargets.legacyCatalogProvider(product);
        if (legacy != null) return legacy;
        if (CatalogSnapshots.hasCatalogTargetProfile(product)) return CatalogSnapshots.find(product);
        return StatefulTargets.entries().contains(product) ? StatefulTargets.require(product) : null;
    }

    private static Object firstProvider(Object... providers) {
        for (Object provider : providers) {
            if (provider != null) return provider;
        }
        return null;
    }

    static String problem(String product, String role) {
        try {
            var relational = RelationalConnections.profile(product);
            if (relational != null && relational.requiresVendor()) JdbcVendorProfiles.require(product);
            if ("SOURCE".equals(role) && (MessageSources.external(product) || BrokerMessageBindings.source(product))) {
                MessageSources.require(product);
                return null;
            }
            if ("SINK".equals(role) && (BrokerMessageBindings.target(product) || MessageConnectors.externalProduct(product))) {
                MessageConnectors.require(product);
                return null;
            }
            if ("SINK".equals(role) && JdbcTargets.external(product)) {
                JdbcTargets.require(product);
                return null;
            }
            if (AnalyticalTargets.legacy(product)
                    && !CatalogSnapshots.hasCatalogProfile(product)) {
                if ("SOURCE".equals(role)) DatabaseSources.require(product);
                if ("SQL".equals(role)) AnalyticalTargets.require(product);
            }
            if (AnalyticalConnectionV1.uses(product, AnalyticalConnectionV1.Transport.PG_MPP))
                AnalyticalJdbcProfile.require(product);
            if (DatabaseSources.externalNative(product)) {
                if ("SOURCE".equals(role)) DatabaseSources.requireExternalSource(product);
                if ("SQL".equals(role)) DataWorkspaces.require(product);
            }
            if ("SOURCE".equals(role) && DatabaseSources.externalConfigured(product))
                DatabaseSources.requireExternalSource(product);
            if (SnapshotFiles.supports(product)) {
                SnapshotFiles.require(product);
                return null;
            }
            if (StatefulTargets.supports(product)) {
                if ("SOURCE".equals(role)) DatabaseSources.require(product);
                if ("SINK".equals(role)) StatefulTargets.require(product);
                if ("SQL".equals(role)) DataWorkspaces.require(product);
                return null;
            }
            if (MessageConnectorV1.known(product)) {
                if ("SOURCE".equals(role)) MessageSources.require(product);
                if ("SINK".equals(role)) MessageConnectors.require(product);
                return null;
            }
            if ("SINK".equals(role) && CatalogSnapshots.hasCatalogTargetProfile(product)) {
                CatalogSnapshots.target(product);
                return null;
            }
            if (AnalyticalTargets.known(product) && "SINK".equals(role)) {
                if (AnalyticalTargets.legacy(product)) AnalyticalTargets.operations(product);
                else AnalyticalTargets.require(product);
                return null;
            }
            if ("SQL".equals(role) && CatalogSnapshots.httpWorkspaceProfile(product)) {
                AnalyticalTargets.operations(product);
                return null;
            }
            if (!"SINK".equals(role) && CatalogSnapshots.hasCatalogProfile(product)) {
                CatalogSnapshots.require(product);
                if ("SQL".equals(role)) JdbcWorkspaces.require(product);
                return null;
            }
            if ("SQL".equals(role) && JdbcWorkspaces.supports(product)) JdbcWorkspaces.require(product);
            if (DatabaseSourceV1.sharesJdbcOptions(product)) {
                if ("SOURCE".equals(role)) DatabaseSources.require(product);
                return null;
            }
            if (JdbcWorkspaces.legacy(product)) {
                switch (role) {
                    case "SOURCE" -> DatabaseSources.require(product);
                    case "SINK" -> JdbcTargets.require(product);
                    case "JOURNAL" -> JournalStores.require(product);
                    default -> { }
                }
                return null;
            }
            return NativeSnapshotWorkspace.providerProblem(product);
        } catch (IllegalStateException | IllegalArgumentException unavailable) {
            return unavailable.getMessage();
        }
    }
}
