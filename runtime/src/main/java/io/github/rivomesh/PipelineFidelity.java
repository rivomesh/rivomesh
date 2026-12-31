package io.github.rivomesh;

import io.github.rivomesh.api.ConversionPlan;
import io.github.rivomesh.api.FidelityProvider.*;
import io.github.rivomesh.api.ReplicationProfile;
import io.github.rivomesh.cdc.*;
import io.github.rivomesh.platform.ReplicationDirectory;

import java.util.*;

/** Negotiates the complete routed schema, independently of the bounded preview window. */
final class PipelineFidelity {
    private static final int PREVIEW_RISK_LIMIT = 16;

    private PipelineFidelity() {}

    // Only diagnostics originating here may be rendered. Provider exceptions can contain credentials.
    private static final class InspectionFailure extends IllegalStateException {
        private InspectionFailure(String code) { super(code); }
    }

    static void requireInspectors(List<Inspector> inspectors) {
        if (inspectors.isEmpty()) throw new InspectionFailure("FIDELITY_INSPECTION_REQUIRED");
    }

    static FidelityPlan inspect(PipelineConfig config, List<TableSchema> tables, Object source,
                                List<Inspector> inspectors) {
        requireInspectors(inspectors);
        var task = TargetPreflightReviews.task(config,source);
        var profile = ReplicationDirectory.inspectionSource(config,source)
                .orElseThrow(() -> new InspectionFailure("FIDELITY_ROUTE_REQUIRED"));
        var inputs = new ArrayList<FidelityPlan.Input>();
        var ids = new HashSet<String>();
        var destinationTables = config.destinationTables(tables);
        for (var target : config.targets) {
            ids.add(target.id);
            var routing = target.routing();
            var conversions = new ArrayList<ConversionPlan>();
            for (var table : destinationTables.apply(target.id)) {
                var destination = routing.resolve(table);
                if (destination == null) continue;
                var conversion = ProjectionPreview.conversion(target,table,routing,destination,task.sourceProduct(),true);
                conversion.columns().forEach(ConversionPlan.Column::requireType);
                conversions.add(conversion);
            }
            conversions.sort(Comparator.comparing(plan -> plan.source().tableId()));
            var plans = List.copyOf(conversions);
            if (plans.isEmpty()) throw new InspectionFailure("FIDELITY_EMPTY_ROUTE");
            var endpoint = TargetPreflightReviews.target(target);
            var matches = inspectors.stream().map(i -> i.bind(task,endpoint,plans)).flatMap(Optional::stream).toList();
            if (matches.isEmpty()) throw new InspectionFailure("FIDELITY_INSPECTION_REQUIRED");
            if (matches.size() > 1) throw new InspectionFailure("FIDELITY_INSPECTION_AMBIGUOUS");
            var pair = matches.getFirst();
            if (!task.sourceProduct().equals(pair.source().product()) || !endpoint.product().equals(pair.target().product()))
                throw new InspectionFailure("FIDELITY_SCOPE_MISMATCH");
            var mode = target.effectiveSyncMode();
            boolean snapshot = mode != PipelineConfig.SyncMode.INCREMENTAL_ONLY;
            boolean changes = mode != PipelineConfig.SyncMode.SNAPSHOT_ONLY;
            var transfer = ReplicationDirectory.rowTransfer(profile,target)
                    .orElseThrow(() -> new InspectionFailure("FIDELITY_TRANSFER_UNSUPPORTED"));
            var sink = transfer.sink();
            var checks = new ArrayList<FidelityPolicy.Requirement>();
            transfer.guarded().stream().sorted().forEach(operation ->
                    checks.add(required(profile,"$","GUARDED_CHANGE",operation.name())));
            var stages = new ArrayList<>(List.of("JOURNAL","CONVERT","BIND","READBACK"));
            if (snapshot) stages.add("SNAPSHOT");
            if (changes) stages.add("DECODE");
            if (snapshot && changes) stages.add("HANDOFF");
            for (var plan : plans) {
                var path = plan.source().tableId();
                if (config.datasetRouting != null) checks.add(required(profile,path,"RESOURCE","DATASET_ROUTING"));
                for (var dim : List.of("STRUCTURE","IDENTITY","ORDER","TRANSACTION","DELIVERY","LIFECYCLE","QUERY"))
                    checks.add(required(profile,path,"RESOURCE",dim));
                for (var column : plan.columns()) for (var stage : stages)
                    for (var dim : List.of("TYPE","VALUE","PRECISION","ENCODING","TIME"))
                        checks.add(required(profile,path+"/"+column.source(),stage,dim));
            }
            var fingerprint = Codec.sha256(Codec.encode(List.of(pair.rulesVersion(),plans,
                    profile.requirements().stream().sorted().toList(),sink.requirements().stream().sorted().toList())));
            var route = new FidelityPlan.Route(target.id,profile.routeId(),profile.handoff().name(),mode.name(),
                    sink.routeId(),fingerprint,FidelityPlan.Policy.AUTO,transfer.rows().stream().sorted().toList(),
                    sink.operations().stream().sorted().toList(),checks);
            inputs.add(new FidelityPlan.Input(route,pair.source(),pair.target(),pair.reader(),pair.writer(),pair.comparator()));
        }
        return FidelityPlan.inspect(ids, inputs);
    }

    static FidelityPolicy.Requirement required(ReplicationProfile profile,String path,String stage,String dimension) {
        return new FidelityPolicy.Requirement(new Check(profile.routeId(),path,stage,dimension),null);
    }

    static FidelityPlan preview(PipelineConfig config,List<TableSchema> tables,Object source,Map<String,Object> view) {
        return preview(config, tables, source, view, TargetPreflightReviews.inspectors(config));
    }

    static FidelityPlan preview(PipelineConfig config, List<TableSchema> tables, Object source,
                        Map<String,Object> view, List<Inspector> inspectors) {
        return preview(config,tables,source,view,inspectors,FidelityPlan.Origin.RESTORE);
    }

    static FidelityPlan preview(PipelineConfig config, List<TableSchema> tables, Object source,
                        Map<String,Object> view, List<Inspector> inspectors, FidelityPlan.Origin origin) {
        // A draft can request fidelity without having an executable reference yet.
        boolean pinned = config.fidelityPlan != null;
        var summary = new LinkedHashMap<String,Object>();
        summary.put("origin",origin);
        summary.put("policy", pinned || origin.draft() ? "AUTO" : "LEGACY");
        summary.put("pinned",pinned);
        if (!pinned && config.targets.stream().anyMatch(t -> t.nativeTypeProfile != null || t.preserveNativeTypes)) {
            summary.put("policy","LEGACY");
            summary.put("reason","FIDELITY_LEGACY_PROFILE_CONFLICT");
            view.put("fidelity",summary);
            return null;
        }
        FidelityPlan plan;
        try {
            plan = inspect(config,tables,source,inspectors);
        } catch (RuntimeException ex) {
            // Keep the legacy fallback limited to the same two validation exception types.
            boolean recoverable = ex instanceof IllegalStateException || ex instanceof IllegalArgumentException;
            var failure = ex instanceof InspectionFailure ? ex : new IllegalStateException("FIDELITY_INSPECTION_FAILED", ex);
            if (pinned || !recoverable) throw failure;
            summary.put("reason", failure.getMessage());
            if (origin.draft()) {
                var requested = new LinkedHashMap<String,Object>();
                for (var target : config.targets) {
                    var policy = FidelityPlan.Policy.AUTO.resolve(config.effectiveSourceType(), target.productId());
                    requested.put(target.id, Map.of("policy",policy, "risks",List.of()));
                }
                summary.put("targets",requested);
                summary.put("admitted",false);
            }
            view.put("fidelity", summary);
            return null;
        }
        if (config.fidelityPlan != null) config.fidelityPlan.verify(plan);
        var results = new LinkedHashMap<String,Object>();
        for (var target : config.targets) {
            var risks = new ArrayList<FidelityPolicy.Decision>();
            int total = 0;
            for (var decision : plan.assessment(target.id).decisions()) {
                var grade = decision.result().grade();
                if (grade == Grade.EXACT || grade == Grade.NOT_APPLICABLE) continue;
                total++;
                if (risks.size() < PREVIEW_RISK_LIMIT) risks.add(decision);
            }
            results.put(target.id, Map.of("policy", plan.policy(target.id), "risks", risks,
                    "riskCount", total, "omittedRiskCount", total - risks.size()));
        }
        summary.put("targets",results);
        summary.put("digest",plan.digest());
        summary.put("admitted",plan.admitted());
        if (plan.admitted()) summary.put("reference",plan.reference());
        view.put("fidelity", summary);
        return plan.admitted() ? plan : null;
    }
}
