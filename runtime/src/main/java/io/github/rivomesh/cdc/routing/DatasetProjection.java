package io.github.rivomesh.cdc.routing;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.cdc.*;
import io.github.rivomesh.cdc.routing.TargetLayout.Location;
import java.util.*;

import static io.github.rivomesh.cdc.routing.LogicalDataset.MergeMode.*;

/** Align source rows once, then use exactly the same logical keys for snapshot and CDC. */
public final class DatasetProjection {
    public record Output(Location location, TableSchema table) {}
    public record Row(Output output, List<Cell> image) {}
    private record Input(TableSchema table, int[] ordinals, String origin) {}

    private final Map<String,Input> inputs = new LinkedHashMap<>();
    private final Map<Location,Output> outputs = new LinkedHashMap<>();
    private final RoutingPlan plan;
    private final boolean qualified;
    private final boolean history;
    private final DatasetRouting config;
    private final Map<String,RoutingField> ranks = new HashMap<>();

    public DatasetRouting routing() { return config; }

    DatasetProjection(DatasetRouting config, List<TableSchema> tables, Map<String,TargetLayout.Scope> scopes,
                      List<PipelineConfig.Target> targets) {
        this.config = config;
        var dataset = config.dataset();
        qualified = dataset.merge() != NONE;
        history = dataset.merge() == CHANGELOG;
        var logical = new TableSchema();
        logical.id = Codec.sha256(dataset.id());
        logical.name = dataset.id();
        logical.database = dataset.id();
        logical.sourceEngine = tables.getFirst().sourceEngine;
        var columns = new LinkedHashMap<String,TableSchema.Column>();
        var indexes = new ArrayList<Map<String,Integer>>();
        boolean union = config.alignment() == DatasetRouting.Alignment.UNION_COLUMNS;
        for (int n = 0; n < tables.size(); n++) {
            var table = tables.get(n);
            if (table.primaryKey.isEmpty() || table.primaryKey.stream().anyMatch(k -> table.columns.get(table.column(k)).nullable)) throw new IllegalArgumentException("ROUTE_PRIMARY_KEY_REQUIRED");
            var mapping = config.renames().isEmpty() ? Map.<String,String>of() : config.renames().get(n);
            mapping.keySet().forEach(table::column);
            var pk = table.primaryKey.stream().map(key -> mapping.getOrDefault(key, key)).toList();
            if (n == 0) logical.primaryKey = pk;
            if (!logical.primaryKey.equals(pk)) throw new IllegalArgumentException("ROUTE_KEYS_INCOMPATIBLE");
            var index = new LinkedHashMap<String,Integer>();
            for (var col : table.columns) {
                var name = mapping.getOrDefault(col.name, col.name);
                if (LogicalDataset.invalid(name) || index.putIfAbsent(name, index.size()) != null)
                    throw new IllegalArgumentException("ROUTE_COLUMN_COLLISION");
                var copy = Codec.decode(Codec.encode(col), TableSchema.Column.class);
                copy.name = name;
                var prior = columns.putIfAbsent(name, copy);
                if (prior != null && !Codec.encode(prior).equals(Codec.encode(copy)))
                    throw new IllegalArgumentException("ROUTE_COLUMN_INCOMPATIBLE");
            }
            if (!union && !index.keySet().equals(indexes.isEmpty() ? columns.keySet() : indexes.getFirst().keySet()))
                throw new IllegalArgumentException("ROUTE_COLUMNS_INCOMPATIBLE");
            indexes.add(index);
        }
        for (int n = 0; n < tables.size(); n++) {
            var table = tables.get(n);
            var index = indexes.get(n);
            int[] offsets = columns.keySet().stream().mapToInt(key -> index.getOrDefault(key, -1)).toArray();
            for (var col : columns.values()) if (!index.containsKey(col.name)) col.nullable = true;
            if (config.decisionField() != null) {
                var ordinal = index.get(config.decisionField());
                if (ordinal == null) throw new IllegalArgumentException("ROUTE_RANK_MISSING");
                var col = table.columns.get(ordinal);
                if (col.nullable || (config.conflict() == DatasetRouting.Conflict.EVENT_TIME
                        ? col.type != TableSchema.Type.TIMESTAMP
                        : !Set.of(TableSchema.Type.INT64,TableSchema.Type.UINT64,TableSchema.Type.DECIMAL).contains(col.type)))
                    throw new IllegalArgumentException("ROUTE_RANK_TYPE_INVALID");
                ranks.put(table.id, new RoutingField(ordinal,col.type,col.precision,col.scale));
            }
            String origin = Codec.encode(dataset.inputs().get(n));
            if (qualified && origin.length() > 1024) throw new IllegalArgumentException("ROUTE_SOURCE_TOO_LONG");
            if (inputs.putIfAbsent(table.id, new Input(table, offsets, origin)) != null)
                throw new IllegalArgumentException("ROUTE_INPUT_DUPLICATE");
        }
        logical.columns.addAll(columns.values());
        if (qualified) {
            // The input set is frozen. Avoid reserving 4 KiB of a composite index for short source names.
            int length = inputs.values().stream().mapToInt(i -> i.origin.length()).max().orElseThrow();
            metadata(logical, "_rm_source", length);
            var keys = new ArrayList<>(logical.primaryKey);
            if (config.conflict() == DatasetRouting.Conflict.SOURCE) keys.addFirst("_rm_source");
            logical.primaryKey = keys;
        }
        if (history) {
            metadata(logical, "_rm_event", 64);
            metadata(logical, "_rm_operation", 16);
            logical.primaryKey = List.of("_rm_event");
        }
        logical.identityKey = logical.primaryKey;
        logical.validate();
        String mapping = Codec.sha256(Codec.encode(List.of(config.alignment(), config.renames(),
                config.conflict(), Objects.toString(config.decisionField(), ""), config.identityIndex(), tables)));
        var spec = new RoutingPlan.Spec(config.revision(), dataset, mapping, config.bindings());
        plan = spec.compile(new RuleCompiler(), logical, scopes);
        for (var binding : spec.bindings()) {
            var location = binding.location();
            var target = targets.stream().filter(t -> t.id.equals(location.targetId())).findFirst().orElseThrow();
            var physical = Codec.decode(Codec.encode(logical), TableSchema.class);
            physical.name = location.object();
            physical.database = target.mappings.entrySet().stream()
                    .filter(e -> e.getValue().equals(location.namespace())).map(Map.Entry::getKey).findFirst()
                    .orElseThrow(() -> new IllegalArgumentException("ROUTE_NAMESPACE_UNBOUND"));
            physical.id = Codec.sha256(Codec.encode(List.of(plan.reference(), location)));
            if (target.providedFile()) {
                var provider = SnapshotFiles.require(target.productId()).provider();
                provider.validateTable(target.fileSettings(null), physical);
            } else {
                var route = target.routing().resolve(physical);
                if (route == null || !location.object().equals(route.table()) || !location.namespace().equals(route.namespace()))
                    throw new IllegalArgumentException("ROUTE_LOCATION_INVALID");
            }
            outputs.put(location, new Output(location, physical));
        }
    }

    /** Positive if the challenger wins. PRIORITY uses frozen source order, independent of arrival. */
    public boolean outranks(String challenger, List<Cell> row, String incumbent, List<Cell> prior) {
        var field = ranks.get(challenger);
        String value = field == null ? null : field.read(row);
        if (field != null && value == null) throw new IllegalArgumentException("ROUTE_RANK_MISSING");
        if (incumbent == null) return true;
        return switch (config.conflict()) {
            case REJECT -> throw new IllegalStateException("ROUTE_GLOBAL_KEY_CONFLICT");
            case PRIORITY -> false;
            case VERSION, EVENT_TIME -> {
                int order = field.compare(value, ranks.get(incumbent).read(prior));
                yield order > 0 || order == 0 && inputs.get(challenger).origin.compareTo(inputs.get(incumbent).origin) < 0;
            }
            case SOURCE -> throw new IllegalStateException("ROUTE_CONFLICT_POLICY_INVALID");
        };
    }

    private static void metadata(TableSchema table, String name, int size) {
        if (table.columns.stream().anyMatch(c -> name.equalsIgnoreCase(c.name)))
            throw new IllegalArgumentException("ROUTE_COLUMN_COLLISION");
        var column = TableSchema.Column.projected(name, TableSchema.Type.STRING, false);
        column.length = size;
        table.columns.add(column);
    }

    public Location destination(List<Cell> projected) { return plan.route(projected).location(); }

    public DatasetPreview preview() {
        return DatasetPreview.sample(plan,outputs.values().iterator().next().table(),config.bindings());
    }

    public RoutingPlan.Reference reference() { return plan.reference(); }
    public List<TableSchema> tables(String targetId) {
        return outputs.values().stream().filter(o -> o.location.targetId().equals(targetId)).map(Output::table).toList();
    }
    public List<Output> outputs() { return List.copyOf(outputs.values()); }
    public List<TableSchema> sources() { return inputs.values().stream().map(Input::table).toList(); }

    public Row project(String table, List<Cell> image, String event, Change.Operation op) {
        var input = inputs.get(table);
        if (input == null) throw new IllegalArgumentException("ROUTE_INPUT_SET_CHANGED");
        if (image == null || image.size() != input.table.columns.size())
            throw new IllegalArgumentException("ROW_WIDTH_INVALID");
        var aligned = new ArrayList<Cell>();
        for (int offset : input.ordinals) {
            var cell = offset < 0 ? Cell.value(null) : image.get(offset);
            if (cell == null || !cell.present) throw new IllegalArgumentException("ROW_IMAGE_INCOMPLETE");
            aligned.add(cell);
        }
        for (var key : input.table.primaryKey)
            if (image.get(input.table.column(key)).value == null) throw new IllegalArgumentException("IDENTITY_IS_NULL");
        if (qualified) aligned.add(Cell.value(input.origin));
        if (history) {
            aligned.add(Cell.value(event));
            aligned.add(Cell.value(op.name()));
        }
        return new Row(outputs.get(plan.route(aligned).location()), aligned);
    }

    public Map<String,SourceTransaction> transactions(SourceTransaction tx) {
        tx.validate();
        if (tx.kind != SourceTransaction.Kind.DATA && tx.kind != SourceTransaction.Kind.BARRIER)
            throw new IllegalArgumentException("ROUTE_DDL_REQUIRES_PLAN");
        var result = new LinkedHashMap<String,SourceTransaction>();
        for (var output : outputs.values()) result.computeIfAbsent(output.location.targetId(), id -> {
            var child = TransactionCopy.header(tx);
            if (child.attributes == null) child.attributes = new TreeMap<>();
            child.attributes.put("datasetPlan", plan.reference().digest());
            return child;
        });
        for (var change : tx.changes) {
            if (change.operation == Change.Operation.BARRIER) continue;
            if (!Set.of(Change.Operation.INSERT, Change.Operation.UPDATE, Change.Operation.DELETE).contains(change.operation))
                throw new IllegalArgumentException("ROUTE_DDL_REQUIRES_PLAN");
            if (change.operation == Change.Operation.INSERT && change.before != null
                    || change.operation == Change.Operation.DELETE && change.after != null)
                throw new IllegalArgumentException("ROUTE_IMAGE_INVALID");
            var source = inputs.get(change.tableId);
            if (source == null || source.table.version != change.schemaVersion)
                throw new IllegalArgumentException("ROUTE_SOURCE_SCHEMA_CHANGED");
            var id = Codec.sha256(Codec.encode(List.of(tx.streamGeneration, tx.id, change.tableId, change.eventId)));
            var before = change.before == null ? null : project(change.tableId, change.before, id, change.operation);
            var after = change.after == null ? null : project(change.tableId, change.after, id, change.operation);
            if (history) add(result, id, null, after != null ? after : before);
            else if (before != null && after != null && before.output != after.output) {
                add(result, id + "-old", before, null);
                add(result, id + "-new", null, after);
            } else add(result, id, before, after);
        }
        return result;
    }

    private static void add(Map<String,SourceTransaction> children, String id, Row before, Row after) {
        var output = (after == null ? before : after).output;
        var mutation = new Change();
        mutation.tableId = output.table.id;
        mutation.schemaVersion = output.table.version;
        mutation.eventId = id;
        mutation.operation = before == null ? Change.Operation.INSERT :
                after == null ? Change.Operation.DELETE : Change.Operation.UPDATE;
        mutation.before = before == null ? null : before.image;
        mutation.after = after == null ? null : after.image;
        children.get(output.location.targetId()).changes.add(mutation);
    }
}
