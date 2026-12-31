package io.github.rivomesh.cdc.routing;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.ReplicationProfile;
import io.github.rivomesh.api.ReplicationProfile.CaptureRequirement;
import io.github.rivomesh.api.ReplicationProfile.ChangeOperation;
import io.github.rivomesh.api.ReplicationProfile.ReplicationCapability;
import io.github.rivomesh.cdc.*;
import io.github.rivomesh.cdc.routing.TargetLayout.Binding;
import io.github.rivomesh.cdc.routing.TargetLayout.Kind;
import io.github.rivomesh.cdc.routing.TargetLayout.Scope;
import java.util.*;

/** A frozen group owns all of its configured targets. Other pipelines keep their ordinary fanout. */
public record DatasetRouting(long revision, LogicalDataset dataset, List<Binding> bindings,
                             Alignment alignment, List<Map<String,String>> renames,
                             Conflict conflict, String decisionField, boolean identityIndex) {
    public enum Conflict { SOURCE, REJECT, PRIORITY, VERSION, EVENT_TIME }

    public DatasetRouting(long revision, LogicalDataset dataset, List<Binding> bindings, Alignment alignment,
                          List<Map<String,String>> renames) {
        this(revision, dataset, bindings, alignment, renames, Conflict.SOURCE, null, false);
    }

    public boolean grouped() { return dataset.inputs().stream().map(LogicalDataset.SourceSelection::sourceId).distinct().count() > 1; }
    public boolean indexed() { return identityIndex || conflict != Conflict.SOURCE; }

    public enum Alignment { STRICT, UNION_COLUMNS, EXPLICIT_MAPPING }

    public DatasetRouting {
        if (revision < 1 || dataset == null || bindings == null || bindings.isEmpty())
            throw new IllegalArgumentException("ROUTE_PLAN_INVALID");
        bindings = List.copyOf(bindings);
        if (conflict == null) conflict = Conflict.SOURCE;
        if (conflict != Conflict.SOURCE && dataset.merge() != LogicalDataset.MergeMode.KEYED_MERGE
                || (conflict == Conflict.VERSION || conflict == Conflict.EVENT_TIME) != (decisionField != null)
                || decisionField != null && LogicalDataset.invalid(decisionField))
            throw new IllegalArgumentException("ROUTE_CONFLICT_POLICY_INVALID");
        if (alignment == null) alignment = Alignment.STRICT;
        renames = renames == null ? List.of() : renames.stream().map(Map::copyOf).toList();
        if (alignment == Alignment.EXPLICIT_MAPPING ? renames.size() != dataset.inputs().size() : !renames.isEmpty())
            throw new IllegalArgumentException("ROUTE_MAPPING_INVALID");
    }

    public void checkCapture(List<ReplicationProfile> routes, boolean snapshot) {
        var required = snapshot ? ReplicationCapability.SNAPSHOT : ReplicationCapability.SNAPSHOT_AND_INCREMENTAL;
        if (routes.stream().noneMatch(route -> route.capabilities().contains(required)
                && (dataset.inputs().size() == 1 || !route.requirements().contains(CaptureRequirement.SINGLE_TABLE))
                && (snapshot || !route.operations().isEmpty()
                && !route.operations().contains(ChangeOperation.DDL)
                && !route.operations().contains(ChangeOperation.TRUNCATE)
                && (indexed() || route.requirements().contains(CaptureRequirement.FULL_ROW_IMAGE)))))
            throw new IllegalArgumentException("ROUTE_CAPTURE_PROFILE_UNSUPPORTED");
    }

    public Map<String, Scope> validate(PipelineConfig config) {
        if (dataset.distribution() == LogicalDataset.Distribution.NATIVE_PARTITION)
            throw new IllegalArgumentException("ROUTE_USE_NATIVE_TABLE_ROUTES");
        if (dataset.inputs().stream().noneMatch(i -> i.sourceId().equals(config.source.clusterId))
                || grouped() && dataset.inputs().stream().anyMatch(i -> !i.sourceId().matches("[A-Za-z0-9_.-]{1,128}")))
            throw new IllegalArgumentException("ROUTE_SOURCE_GROUP_REQUIRED");
        var scopes = new TreeMap<String, Scope>();
        var endpoints = new HashSet<String>();
        for (var target : config.targets) {
            boolean file = target.providedFile();
            if (target.effectiveSyncMode() == PipelineConfig.SyncMode.INCREMENTAL_ONLY
                    || target.explicitTablesOnly || !target.tableRoutes.isEmpty() || target.reuseBusinessStructure()
                    || target.preserveNativeTypes || target.nativeTypeProfile != null || target.existingForeignKeys
                    || target.uniquePolicy != JdbcSink.UniquePolicy.DOWNGRADE_BUSINESS || config.journal.splitStoreHandoff)
                throw new IllegalArgumentException("ROUTE_TARGET_MODE_UNSUPPORTED");
            if (file) {
                if (!config.onlySnapshots() || bindings.size() != 1
                        || !SnapshotFiles.require(target.productId()).provider().supportsMergedSnapshot())
                    throw new IllegalArgumentException("ROUTE_FILE_SNAPSHOT_REQUIRED");
            } else if (!target.product.jdbcSink() || target.product.usesProductSessionWriter())
                throw new IllegalArgumentException("ROUTE_TRANSACTIONAL_TARGET_REQUIRED");
            if (!config.onlySnapshots() && (target.effectiveSyncMode() == PipelineConfig.SyncMode.SNAPSHOT_ONLY
                    || dataset.merge() == LogicalDataset.MergeMode.UNION_ALL))
                throw new IllegalArgumentException("ROUTE_SNAPSHOT_MODE_REQUIRED");
            var identity = Codec.sha256(config.routingEndpoint(target));
            if (!endpoints.add(identity)) throw new IllegalArgumentException("ROUTE_USE_ONE_WRITER_PER_DATABASE");
            scopes.put(target.id, new Scope(identity, file ? Kind.FILE_PARTITION : Kind.TABLE, 63,
                    Set.of(target.metadataSchema), Set.of()));
        }
        var used = new HashSet<String>();
        for (var binding : bindings) {
            var location = binding.location();
            used.add(location.targetId());
            // The configured connection selects the database. Never silently ignore a database override.
            if (!location.database().isEmpty() || !location.partition().isEmpty())
                throw new IllegalArgumentException("ROUTE_LOCATION_OVERRIDE_UNSUPPORTED");
        }
        if (!scopes.keySet().equals(used)) throw new IllegalArgumentException("ROUTE_TARGET_SET_MISMATCH");
        return scopes;
    }

    public DatasetProjection compile(PipelineConfig config, Collection<TableSchema> tables) {
        var scopes = validate(config);
        var inputs = new LinkedHashMap<LogicalDataset.SourceSelection,TableSchema>();
        var members = new HashMap<String,LogicalDataset.SourceSelection>();
        if (grouped()) for (var input : dataset.inputs()) members.put(Codec.sha256(Codec.encode(input)),input);
        for (var table : tables) {
            table.validate();
            var key = members.isEmpty() ? new LogicalDataset.SourceSelection(config.source.clusterId, table.database,
                    table.schema, table.name) : members.get(table.id);
            if (key == null || !key.database().equals(table.database) || !key.table().equals(table.name)
                    || !key.namespace().equals(Objects.toString(table.schema,"")))
                throw new IllegalArgumentException("ROUTE_INPUT_SET_CHANGED");
            if (inputs.putIfAbsent(key,table) != null) throw new IllegalArgumentException("ROUTE_INPUT_DUPLICATE");
        }
        if (!inputs.keySet().equals(new HashSet<>(dataset.inputs())))
            throw new IllegalArgumentException("ROUTE_INPUT_SET_CHANGED");
        return new DatasetProjection(this, dataset.inputs().stream().map(inputs::get).toList(), scopes, config.targets);
    }
}
