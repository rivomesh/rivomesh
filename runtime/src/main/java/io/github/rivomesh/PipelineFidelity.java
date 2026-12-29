package io.github.rivomesh;

import io.github.rivomesh.api.ConnectorCapability.Role;
import io.github.rivomesh.api.ConversionPlan;
import io.github.rivomesh.api.FidelityProvider.*;
import io.github.rivomesh.api.ReplicationProfile;
import io.github.rivomesh.cdc.*;
import io.github.rivomesh.platform.ReplicationDirectory;

import java.util.*;

import static io.github.rivomesh.api.ReplicationProfile.ReplicationCapability.*;

/** Negotiates the complete routed schema, independently of the bounded preview window. */
final class PipelineFidelity {
    private PipelineFidelity() {}

    static FidelityPlan inspect(PipelineConfig config, List<TableSchema> tables, Object source,
                                List<Inspector> inspectors) {
        var task = TargetPreflightReviews.task(config);
        var profiles = ReplicationDirectory.profiles(task.sourceProduct(), Role.SOURCE);
        var selected = source instanceof ReplicationProfile.BoundCapture bound && !config.onlySnapshots()
                ? bound.captureRouteId() : config.source.captureRouteId;
        if (selected != null) profiles = profiles.stream().filter(p -> p.routeId().equals(selected)).toList();
        if (profiles.size() != 1) throw new IllegalStateException("FIDELITY_ROUTE_REQUIRED");
        var profile = profiles.getFirst();
        var inputs = new ArrayList<FidelityPlan.Input>();
        var ids = new HashSet<String>();
        for (var target : config.targets) {
            ids.add(target.id);
            var routing = target.routing();
            var conversions = new ArrayList<ConversionPlan>();
            for (var table : tables) {
                var destination = routing.resolve(table);
                if (destination == null) continue;
                var conversion = ProjectionPreview.conversion(target,table,routing,destination,task.sourceProduct());
                conversion.columns().forEach(ConversionPlan.Column::requireType);
                conversions.add(conversion);
            }
            conversions.sort(Comparator.comparing(plan -> plan.source().tableId()));
            var plans = List.copyOf(conversions);
            if (plans.isEmpty()) throw new IllegalStateException("FIDELITY_EMPTY_ROUTE");
            var endpoint = TargetPreflightReviews.target(target);
            var matches = inspectors.stream().map(i -> i.bind(task,endpoint,plans)).flatMap(Optional::stream).toList();
            if (matches.size() != 1) throw new IllegalStateException("FIDELITY_INSPECTION_REQUIRED");
            var pair = matches.getFirst();
            if (!task.sourceProduct().equals(pair.source().product()) || !endpoint.product().equals(pair.target().product()))
                throw new IllegalStateException("FIDELITY_SCOPE_MISMATCH");
            var mode = target.effectiveSyncMode();
            boolean snapshot = mode != PipelineConfig.SyncMode.INCREMENTAL_ONLY;
            boolean changes = mode != PipelineConfig.SyncMode.SNAPSHOT_ONLY;
            var operations = changes ? profile.operations() : Set.<ReplicationProfile.ChangeOperation>of();
            var sinks = ReplicationDirectory.profiles(endpoint.product(), Role.SINK).stream()
                    .filter(p -> profile.supportsTransferTo(p, snapshot, operations)).toList();
            if (sinks.size() != 1 || changes && !profile.capabilities().contains(INCREMENTAL)
                    && !profile.capabilities().contains(STREAM_CONSUME)
                    || snapshot && changes && !profile.capabilities().contains(SNAPSHOT_AND_INCREMENTAL))
                throw new IllegalStateException("FIDELITY_TRANSFER_UNSUPPORTED");
            var sink = sinks.getFirst();
            var checks = new ArrayList<FidelityPolicy.Requirement>();
            var stages = new ArrayList<>(List.of("JOURNAL","CONVERT","BIND","READBACK"));
            if (snapshot) stages.add("SNAPSHOT");
            if (changes) stages.add("DECODE");
            if (snapshot && changes) stages.add("HANDOFF");
            for (var plan : plans) {
                var path = plan.source().tableId();
                for (var dim : List.of("STRUCTURE","IDENTITY","ORDER","TRANSACTION","DELIVERY","LIFECYCLE","QUERY"))
                    checks.add(required(profile,path,"RESOURCE",dim));
                for (var column : plan.columns()) for (var stage : stages)
                    for (var dim : List.of("TYPE","VALUE","PRECISION","ENCODING","TIME"))
                        checks.add(required(profile,path+"/"+column.source(),stage,dim));
            }
            var fingerprint = Codec.sha256(Codec.encode(List.of(pair.rulesVersion(),plans,
                    profile.requirements().stream().sorted().toList(),sink.requirements().stream().sorted().toList())));
            var route = new FidelityPlan.Route(target.id,profile.routeId(),profile.handoff().name(),mode.name(),
                    sink.routeId(),fingerprint,FidelityPlan.Policy.AUTO,operations.stream().sorted().toList(),
                    sink.operations().stream().sorted().toList(),checks);
            inputs.add(new FidelityPlan.Input(route,pair.source(),pair.target(),pair.reader(),pair.writer(),pair.comparator()));
        }
        return FidelityPlan.inspect(ids, inputs);
    }

    static FidelityPolicy.Requirement required(ReplicationProfile profile,String path,String stage,String dimension) {
        return new FidelityPolicy.Requirement(new Check(profile.routeId(),path,stage,dimension),null);
    }

    static void preview(PipelineConfig config,List<TableSchema> tables,Object source,Map<String,Object> view) {
        preview(config, tables, source, view, TargetPreflightReviews.inspectors());
    }

    static void preview(PipelineConfig config, List<TableSchema> tables, Object source,
                        Map<String,Object> view, List<Inspector> inspectors) {
        if (config.fidelityPlan == null && inspectors.isEmpty()) {
            view.put("fidelity", Map.of("policy","LEGACY","reason","FIDELITY_INSPECTION_REQUIRED"));
            return;
        }
        FidelityPlan plan;
        try {
            plan = inspect(config,tables,source,inspectors);
        } catch (IllegalStateException | IllegalArgumentException ex) {
            if (config.fidelityPlan != null) throw ex;
            view.put("fidelity", Map.of("policy","LEGACY","reason","FIDELITY_INSPECTION_REQUIRED"));
            return;
        }
        if (config.fidelityPlan != null) config.fidelityPlan.verify(plan);
        var results = new LinkedHashMap<String,Object>();
        for (var target : config.targets) {
            var risks = plan.assessment(target.id).decisions().stream()
                    .filter(d -> d.result().grade() != Grade.EXACT).limit(16).toList();
            results.put(target.id,Map.of("policy",plan.policy(target.id),"risks",risks));
        }
        view.put("fidelity", Map.of("policy", config.fidelityPlan == null ? "LEGACY" : "AUTO",
                "targets",results,"digest",plan.digest(),"admitted",plan.admitted()));
    }
}
