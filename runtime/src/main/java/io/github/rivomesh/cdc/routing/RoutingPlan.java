package io.github.rivomesh.cdc.routing;

import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.cdc.routing.TargetLayout.Binding;
import io.github.rivomesh.cdc.routing.TargetLayout.Location;
import io.github.rivomesh.cdc.routing.TargetLayout.Scope;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Compiled against the logical schema after column alignment. Rebind only against the saved reference. */
public final class RoutingPlan {
    public record Reference(long revision, String digest) {
        public Reference {
            if (revision < 1 || digest == null || !digest.matches("[0-9a-f]{64}"))
                throw new IllegalArgumentException("ROUTE_REFERENCE_INVALID");
        }
    }

    /** The mapping digest pins input alignment and identity policy independently of the output schema. */
    public record Spec(long revision, LogicalDataset dataset, String mappingDigest, List<Binding> bindings) {
        public Spec {
            if (revision < 1 || dataset == null || mappingDigest == null || !mappingDigest.matches("[0-9a-f]{64}")
                    || bindings == null || bindings.isEmpty()) throw new IllegalArgumentException("ROUTE_PLAN_INVALID");
            bindings = bindings.stream().sorted(java.util.Comparator.comparing(b -> Codec.encode(b.path()))).toList();
        }

        public RoutingPlan compile(RuleCompiler compiler, TableSchema logicalSchema, Map<String, Scope> scopes) {
            return new RoutingPlan(this, compiler, logicalSchema, scopes);
        }

        public RoutingPlan restore(Reference saved, RuleCompiler compiler, TableSchema schema, Map<String, Scope> scopes) {
            var plan = compile(compiler, schema, scopes);
            if (!plan.reference.equals(saved)) throw new IllegalStateException("ROUTE_PLAN_CHANGED");
            return plan;
        }
    }

    public record Decision(List<String> path, Location location) {}

    private final Reference reference;
    private final RuleCompiler.Rule rule;
    private final TargetLayout layout;

    private RoutingPlan(Spec spec, RuleCompiler compiler, TableSchema schema, Map<String, Scope> scopes) {
        var zones = new HashMap<String, String>();
        if (spec.dataset.rule() == null) {
            schema.validate();
            rule = new RuleCompiler.Rule(row -> List.of(), limit -> Set.of(List.of()));
        } else {
            rule = compiler.compile(schema, spec.dataset.rule(), zones);
        }
        layout = new TargetLayout(spec.bindings, scopes, rule.paths(spec.bindings.size()));
        var usedScopes = new HashMap<String, Scope>();
        for (var binding : spec.bindings) {
            String id = binding.location().targetId();
            usedScopes.put(id, scopes.get(id));
        }
        // Convert parameter trees to maps so JSON object key order cannot change a checkpoint.
        var identity = Map.of("codec", 1, "spec", spec, "schema", schema, "zones", zones, "targets", usedScopes);
        var canonical = Codec.JSON.convertValue(identity, Map.class);
        reference = new Reference(spec.revision, Codec.sha256(Codec.encode(canonical)));
    }

    public Reference reference() { return reference; }

    public Decision route(List<Cell> row) {
        var path = rule.evaluate(row);
        return new Decision(path, layout.resolve(path));
    }
}
