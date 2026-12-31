package io.github.rivomesh.cdc.routing;

import io.github.rivomesh.TargetOwnership;
import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.cdc.routing.LogicalDataset.SourceSelection;
import io.github.rivomesh.cdc.routing.RoutingPlan.Spec;
import io.github.rivomesh.cdc.routing.TargetLayout.Binding;
import io.github.rivomesh.cdc.routing.TargetLayout.Location;
import io.github.rivomesh.cdc.routing.TargetLayout.Scope;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.github.rivomesh.cdc.routing.LogicalDataset.Distribution.*;
import static io.github.rivomesh.cdc.routing.LogicalDataset.MergeMode.*;
import static io.github.rivomesh.cdc.routing.TargetLayout.Kind.*;
import static org.junit.jupiter.api.Assertions.*;

class RoutingPlanTest {
    private static final RuleCompiler COMPILER = new RuleCompiler();
    private static final String MAPPING = Codec.sha256("strict");
    private static final Scope TABLES = new Scope("cluster", TABLE, 63, Set.of("metadata"), Set.of("lease", "journal"));
    private static final Map<String, Scope> TARGETS = Map.of("primary", TABLES, "alias", TABLES,
            "lake", new Scope("warehouse", FILE_PARTITION, 128, Set.of(), Set.of("manifest")));
    private static final List<SourceSelection> INPUTS = List.of(
            new SourceSelection("a", "sales", "", "orders_00"),
            new SourceSelection("a", "sales", "", "orders_01"));
    private static final LogicalDataset ORDERS = new LogicalDataset("orders", INPUTS, KEYED_MERGE, SHARDED,
            new RuleCompiler.Definition("MODULO", 1, Codec.JSON.valueToTree(Map.of("field", "tenant", "buckets", 2))));
    private static final Binding EVEN = table("0", "primary", "even");
    private static final Binding ODD = table("1", "primary", "odd");

    private static Binding table(String bucket, String connection, String name) {
        return new Binding(List.of(bucket), new Location(connection, "db", "curated", name, ""));
    }

    private static TableSchema schema() {
        var schema = new TableSchema();
        schema.id = "logical";
        schema.database = "sales";
        schema.name = "orders";
        schema.columns.add(TableSchema.Column.projected("tenant", TableSchema.Type.INT64, false));
        schema.columns.add(TableSchema.Column.projected("created", TableSchema.Type.TIMESTAMP, false));
        return schema;
    }

    private static Spec plan(Binding... entries) {
        return new Spec(7, ORDERS, MAPPING, List.of(entries));
    }

    private static void reject(String error, Binding... bindings) {
        assertEquals(error, assertThrows(IllegalArgumentException.class,
                () -> plan(bindings).compile(COMPILER, schema(), TARGETS)).getMessage());
    }

    @Test void allDeclaredPathsMustHaveOneDistinctValidatedDestination() {
        reject("ROUTE_LAYOUT_INCOMPLETE", EVEN);
        reject("ROUTE_LAYOUT_INCOMPLETE", EVEN, table("2", "primary", "two"));
        reject("ROUTE_BINDING_DUPLICATE", EVEN, table("0", "primary", "other"));
        reject("TABLE_ROUTE_COLLISION", EVEN, table("1", "alias", "EVEN"));
        reject("TABLE_ROUTE_DESTINATION_RESERVED", EVEN, table("1", "primary", TargetOwnership.CURRENT_TABLE));
        reject("TABLE_ROUTE_DESTINATION_RESERVED", EVEN, table("1", "primary", "LEASE"));
        reject("TARGET_IDENTIFIER_INVALID", EVEN, table("1", "primary", "表".repeat(22)));
        reject("ROUTE_TARGET_UNKNOWN", EVEN, table("1", "missing", "other"));
        reject("ROUTE_PATH_INVALID", EVEN, table("1", "lake", "../orders"));
    }

    @Test void restoreBindsInputsAlgorithmSchemaAndPhysicalDestinations() {
        var spec = plan(EVEN, ODD);
        var source = schema();
        var live = spec.compile(COMPILER, source, TARGETS);
        var saved = Codec.decode(Codec.encode(live.reference()), RoutingPlan.Reference.class);
        var loaded = Codec.decode(Codec.encode(plan(ODD, EVEN)), Spec.class);
        var restored = loaded.restore(saved, COMPILER, source, TARGETS);
        for (int i = -100; i <= 100; i++) {
            var row = List.of(Cell.value(Integer.toString(i)), Cell.missing());
            assertEquals(live.route(row), restored.route(row));
            assertEquals(i % 2 == 0 ? EVEN.location() : ODD.location(), restored.route(row).location());
        }
        var otherSource = new LogicalDataset("orders", INPUTS.subList(0, 1), KEYED_MERGE, SHARDED, ORDERS.rule());
        var hash = new LogicalDataset("orders", INPUTS, KEYED_MERGE, SHARDED,
                new RuleCompiler.Definition("HASH_MOD", 1,
                        Codec.JSON.valueToTree(Map.of("fields", List.of("tenant"), "buckets", 2))));
        for (var changed : List.of(plan(EVEN, table("1", "primary", "new_odd")),
                new Spec(8, ORDERS, MAPPING, spec.bindings()),
                new Spec(7, ORDERS, Codec.sha256("new mapping"), spec.bindings()),
                new Spec(7, otherSource, MAPPING, spec.bindings()),
                new Spec(7, hash, MAPPING, spec.bindings()))) {
            assertEquals("ROUTE_PLAN_CHANGED", assertThrows(IllegalStateException.class,
                    () -> changed.restore(saved, COMPILER, source, TARGETS)).getMessage());
        }
        source.columns.getFirst().type = TableSchema.Type.UINT64;
        assertThrows(IllegalStateException.class, () -> loaded.restore(saved, COMPILER, source, TARGETS));
        assertEquals(ODD.location(), live.route(List.of(Cell.value("-1"), Cell.missing())).location());
    }

    @Test void unshardedUnionTargetsOnePhysicalDataset() {
        var dataset = new LogicalDataset("orders", INPUTS, UNION_ALL, SINGLE, null);
        var file = new Location("lake", null, null, "ods_orders", null);
        var spec = new Spec(1, dataset, MAPPING, List.of(new Binding(List.of(), file)));
        var plan = spec.compile(COMPILER, schema(), TARGETS);
        assertEquals(file, plan.route(List.of(Cell.value("42"), Cell.value("2025-01-01T00:00:00Z"))).location());
    }

    @Test void finiteWindowsComposeWithBucketsAndNeverInventPartitions() {
        var definition = Codec.decode("""
                {"type":"PIPELINE","version":1,"parameters":{"steps":[
                  {"type":"TIME_WINDOW","version":1,"parameters":{"field":"created","unit":"MONTH",
                   "zone":"Asia/Shanghai","windows":["2025-01-01T00:00:00Z"]}},
                  {"type":"MODULO","version":1,"parameters":{"field":"tenant","buckets":2}}
                ]}}""", RuleCompiler.Definition.class);
        var dataset = new LogicalDataset("orders", INPUTS, UNION_ALL, SHARDED, definition);
        var even = new Binding(List.of("2025-01","0"), new Location("lake", "", "", "ods", "jan-0"));
        var odd = new Binding(List.of("2025-01","1"), new Location("lake", "", "", "ods", "jan-1"));
        var spec = new Spec(1, dataset, MAPPING, List.of(even, odd));
        var plan = spec.compile(COMPILER, schema(), TARGETS);
        assertEquals(odd.location(), plan.route(List.of(Cell.value("7"), Cell.value("2024-12-31T16:00:00Z"))).location());
        assertEquals("ROUTE_WINDOW_OUTSIDE_PLAN", assertThrows(IllegalArgumentException.class,
                () -> plan.route(List.of(Cell.value("7"), Cell.value("2025-01-31T16:00:00Z")))).getMessage());
        assertThrows(IllegalArgumentException.class,
                () -> new Spec(1, dataset, MAPPING, List.of(even)).compile(COMPILER, schema(), TARGETS));
        var changed = Codec.decode(Codec.encode(spec).replace("Asia/Shanghai", "UTC"), Spec.class);
        assertThrows(IllegalStateException.class, () -> changed.restore(plan.reference(), COMPILER, schema(), TARGETS));
    }
}
