package io.github.rivomesh.platform;

import io.github.rivomesh.api.ConnectorCapability.Role;
import io.github.rivomesh.api.ReplicationProfile;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.api.ReplicationProfile.ChangeOperation;
import io.github.rivomesh.api.ReplicationProfile.CaptureRequirement;
import java.io.IOException;
import java.util.*;
import static io.github.rivomesh.api.ReplicationProfile.ReplicationCapability.*;

/** Existing products declare shared routes in data. New adapters may supply their own profiles. */
public final class ReplicationDirectory {
    private ReplicationDirectory() {}

    record Demand(List<ReplicationProfile> sinks, boolean snapshot, boolean changes,
                  Set<ChangeOperation> guarded) {
        Demand {
            sinks = List.copyOf(sinks);
            guarded = Set.copyOf(guarded);
            if (!snapshot && !changes) throw new IllegalArgumentException("EMPTY_TRANSFER_MODE");
        }

        boolean accepts(ReplicationProfile route) {
            Set<ChangeOperation> operations = !changes ? Set.of()
                    : guarded.isEmpty() ? route.operations() : guarded;
            if (changes && operations.isEmpty()) return false;
            return sinks.stream().anyMatch(sink -> route.supportsTransferTo(sink, snapshot, operations));
        }
    }

    private static Demand demand(String target, boolean snapshot, boolean changes) {
        Object writer = provider(target, Role.SINK);
        var sinks = routes(writer, target, Role.SINK);
        var required = writer instanceof ReplicationProfile.GuardedTarget guard
                ? guard.requiredSourceOperations() : Set.<ChangeOperation>of();
        return new Demand(sinks, snapshot, changes, required);
    }

    public static void validateTransfer(String source, String target, boolean snapshot, boolean changes) {
        validate(routes(provider(source,Role.SOURCE), source, Role.SOURCE),
                List.of(demand(target, snapshot, changes)), null);
    }

    /** Providers still validate baseline ownership, key representation and replay semantics.
     * During config parsing, table metadata is unavailable. Check it again at discovery. */
    public static void validateTask(PipelineConfig config, List<TableSchema> tables) {
        validateTask(config,tables,null);
    }

    public static String validateTask(PipelineConfig config, List<TableSchema> tables,
                                      io.github.rivomesh.cdc.SourceAdapter opened) {
        String source = config.effectiveSourceType();
        var demands = config.targets.stream().map(target -> demand(target.productId(),
                target.effectiveSyncMode() != PipelineConfig.SyncMode.INCREMENTAL_ONLY,
                target.effectiveSyncMode() != PipelineConfig.SyncMode.SNAPSHOT_ONLY)).toList();
        var routes = routes(provider(source,Role.SOURCE),source,Role.SOURCE);
        String requested = config.source.captureRouteId;
        if (requested != null) {
            if (config.onlySnapshots()) throw new IllegalArgumentException("CAPTURE_ROUTE_REQUIRES_CHANGES");
            var matching = routes.stream().filter(route -> route.routeId().equals(requested)
                    && route.capabilities().contains(INCREMENTAL)).toList();
            if (matching.isEmpty()) throw new IllegalArgumentException("CAPTURE_ROUTE_UNDECLARED");
            if (!config.coordinatedOutbox() && (!(provider(source,Role.SOURCE) instanceof io.github.rivomesh.api.CaptureProvider factory)
                    || !factory.captureFactories().containsKey(requested)))
                throw new IllegalArgumentException("CAPTURE_ROUTE_UNAVAILABLE");
            if (opened != null && (!(opened instanceof ReplicationProfile.BoundCapture bound)
                    || !requested.equals(bound.captureRouteId()))) throw new IllegalStateException("CAPTURE_ROUTE_CHANGED");
            routes = matching;
        }
        if (opened == null || config.onlySnapshots() || routes.isEmpty()) {
            validate(routes, demands, tables);
            return null;
        }
        var selected = selectedSource(routes, opened);
        validate(List.of(selected),demands,tables);
        return selected.routeId();
    }

    static ReplicationProfile selectedSource(List<ReplicationProfile> routes, Object opened) {
        if (opened instanceof ReplicationProfile.BoundCapture bound) {
            String id = bound.captureRouteId();
            return routes.stream().filter(r -> r.routeId().equals(id)).findFirst()
                    .orElseThrow(() -> new IllegalArgumentException("CAPTURE_ROUTE_UNDECLARED"));
        }
        if (routes.size() != 1) throw new IllegalArgumentException("CAPTURE_ROUTE_REQUIRED");
        return routes.getFirst();
    }

    static String captureLabel(List<ReplicationProfile> routes, String protocol, String override) {
        if (override != null) return override;
        if (protocol != null) return protocol;
        if (routes.stream().anyMatch(r -> r.capabilities().contains(STREAM_CONSUME))) return "MESSAGE";
        if (routes.stream().noneMatch(r -> r.capabilities().contains(INCREMENTAL))) return "SNAPSHOT_ONLY";
        return routes.stream().allMatch(r -> r.verification() == ReplicationProfile.VerificationStatus.EXPERIMENTAL)
                ? "EXPERIMENTAL_CDC" : "CDC";
    }

    static void validate(List<ReplicationProfile> sources, List<Demand> targets, List<TableSchema> tables) {
        // Legacy and message transfers retain their existing provider-specific checks.
        if (sources.isEmpty() || sources.stream().allMatch(r -> r.capabilities().contains(STREAM_CONSUME))) return;
        var candidates = new ArrayList<>(sources);
        boolean snapshot = false, changes = false;
        for (var target : targets) {
            if (target.sinks().stream().allMatch(r -> r.capabilities().contains(STREAM_PUBLISH)
                    || r.capabilities().equals(Set.of(TARGET_APPLY)))) continue;
            snapshot |= target.snapshot();
            changes |= target.changes();
            candidates.removeIf(route -> !target.accepts(route));
            if (candidates.isEmpty()) {
                if (target.snapshot() && sources.stream().noneMatch(r -> r.capabilities().contains(SNAPSHOT)))
                    throw new IllegalArgumentException("SOURCE_SNAPSHOT_CAPTURE_UNSUPPORTED");
                if (target.snapshot() && target.sinks().stream().noneMatch(r -> r.capabilities().contains(SNAPSHOT_APPLY)))
                    throw new IllegalArgumentException("TARGET_SNAPSHOT_APPLY_UNSUPPORTED");
                if (target.changes() && target.sinks().stream().noneMatch(r -> r.capabilities().contains(INCREMENTAL_APPLY)))
                    throw new IllegalArgumentException("TARGET_INCREMENTAL_APPLY_UNSUPPORTED");
                if (target.changes() && sources.stream().noneMatch(r -> r.capabilities().contains(INCREMENTAL)))
                    throw new IllegalArgumentException("SOURCE_INCREMENTAL_CAPTURE_UNSUPPORTED");
                if (sources.stream().anyMatch(target::accepts))
                    throw new IllegalArgumentException("SOURCE_COMMON_ROUTE_REQUIRED");
                throw new IllegalArgumentException("REPLICATION_ROUTE_INCOMPATIBLE");
            }
        }
        // A single reader must guarantee handoff even when two sinks split the phases.
        if (snapshot && changes)
            candidates.removeIf(route -> !route.capabilities().contains(SNAPSHOT_AND_INCREMENTAL));
        if (candidates.isEmpty()) throw new IllegalArgumentException("SOURCE_COMMON_ROUTE_REQUIRED");
        if (changes && tables != null && tables.stream().anyMatch(t -> t.primaryKey.isEmpty())
                && candidates.stream().allMatch(r -> r.requirements().contains(CaptureRequirement.PRIMARY_KEY)))
            throw new IllegalArgumentException("SOURCE_CAPTURE_PRIMARY_KEY_REQUIRED");
    }

    public static List<ReplicationProfile> profiles(String product, Role role) {
        return routes(provider(product,role),product,role);
    }

    private static Object provider(String product, Role role) {
        var nativeProvider = io.github.rivomesh.cdc.NativeSnapshots.find(product);
        if (nativeProvider != null) return nativeProvider;
        return InstalledProductRoles.catalogProvider(product, role.name(), false);
    }

    private record Key(String product, Role role) {}
    private record Group(List<String> products, Role role, List<ReplicationProfile> routes) {}
    private static final Map<Key,List<ReplicationProfile>> BUILT_IN = read();

    private static Map<Key,List<ReplicationProfile>> read() {
        Map<Key,List<ReplicationProfile>> index = new HashMap<>();
        try (var in = ReplicationDirectory.class.getResourceAsStream("/replication-routes.json")) {
            for (var group : Codec.JSON.readValue(in, Group[].class)) {
                for (String product : group.products()) {
                    var key = new Key(product, group.role());
                    if (index.putIfAbsent(key, check(group.role(), group.routes())) != null)
                        throw new IllegalStateException("DUPLICATE_REPLICATION_ROLE " + key);
                }
            }
        } catch (IOException e) {
            throw new IllegalStateException("INVALID_REPLICATION_DIRECTORY", e);
        }
        return Map.copyOf(index);
    }

    private static List<ReplicationProfile> check(Role role, List<ReplicationProfile> routes) {
        if (routes.stream().map(ReplicationProfile::routeId).distinct().count() != routes.size())
            throw new IllegalArgumentException("DUPLICATE_REPLICATION_ROUTE");
        for (var route : routes) {
            boolean target = route.capabilities().contains(TARGET_APPLY) || route.capabilities().contains(STREAM_PUBLISH);
            if (target != (role == Role.SINK) || target && route.mechanism()!=null)
                throw new IllegalArgumentException("INVALID_REPLICATION_ROLE");
        }
        return List.copyOf(routes);
    }

    static List<ReplicationProfile> routes(Object provider, String product, Role role) {
        if (role == Role.JOURNAL || provider == null) return List.of();
        if (provider instanceof ReplicationProfile.Provider declared) {
            var contribution = check(role, declared.replicationProfiles(product, role));
            if (!contribution.isEmpty()) return contribution;
        }
        return BUILT_IN.getOrDefault(new Key(product, role), List.of());
    }
}
