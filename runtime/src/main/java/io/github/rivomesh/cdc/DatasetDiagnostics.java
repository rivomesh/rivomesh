package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import java.util.*;

/** Never deserialize transaction rows for diagnostics. The UI only reads journal metadata. */
public final class DatasetDiagnostics {
    private DatasetDiagnostics() {}

    public static Map<String,Object> summary(PipelineConfig config, JdbcJournal journal, long head) throws Exception {
        var route = Objects.requireNonNull(config.datasetRouting);
        var result = new LinkedHashMap<String,Object>();
        result.put("revision",route.revision());
        var rule = route.dataset().rule();
        result.put("rule",rule == null ? "SINGLE" : rule.type()+"@"+rule.version());
        result.put("outputs",route.bindings().size());
        var subs = journal.subscriptions();
        long ack = subs.stream().mapToLong(s -> s.acknowledged).min().orElseThrow();
        long pending = Math.max(0,head-ack);
        var counts = new TreeMap<String,Long>();
        route.dataset().inputs().forEach(i -> counts.put(i.sourceId(),0L));
        if (!route.grouped()) counts.put(config.source.clusterId,pending);
        else if (pending > 0) {
            // Bound status reads even when the writer has been paused for a long time.
            try (var conn = journal.connect(); var query = conn.prepareStatement(
                    "SELECT transaction_id FROM " + journal.table("log")
                            + " WHERE pipeline_id=? AND stream_seq>? AND stream_seq<=? ORDER BY stream_seq")) {
                query.setString(1,config.pipelineId);
                query.setLong(2,ack);
                query.setLong(3,ack+Math.min(1000,pending));
                try (var rows = query.executeQuery()) {
                    while (rows.next()) {
                        String id = rows.getString(1);
                        int end = id.indexOf('/');
                        if (end > 0) counts.computeIfPresent(id.substring(0,end),(ignored,n) -> n+1);
                    }
                }
            }
        }
        result.put("pending",pending);
        result.put("pendingBySource",counts);
        result.put("sampled",counts.values().stream().mapToLong(Long::longValue).sum()!=pending);
        if (subs.stream().anyMatch(s -> "PAUSED".equals(s.state)))
            result.put("blockedAt",pending == 0 ? "SNAPSHOT" : Long.toString(ack+1));
        return result;
    }

    /** Explicit on-demand CLI request. Reads existing receipts only, never activates a writer. */
    public static Map<String,Object> inspect(PipelineConfig config, JdbcJournal journal) throws Exception {
        if (config.datasetRouting == null) throw new IllegalArgumentException("ROUTE_PLAN_REQUIRED");
        journal.verifyIdentity(config.fingerprint(),config.subscribers());
        var status = journal.status();
        var result = summary(config,journal,(long)status.get("lastSequence"));
        var projection = config.datasetRouting.compile(config,journal.schemas());
        result.put("plan",projection.reference());
        var byShard = new TreeMap<String,Long>();
        boolean complete = true;
        for (var target : config.targets) {
            if (target.providedFile()) { complete=false; continue; }
            var settings = config.targetSettings(target,(String)status.get("generation"));
            var snapshots = JdbcSink.readSnapshotReceipts(settings,projection.tables(target.id));
            for (var receipt : snapshots.entrySet()) {
                byShard.put(receipt.getKey(),receipt.getValue().rows);
                complete &= "COMPLETE".equals(receipt.getValue().state);
            }
        }
        result.put("snapshotByShard",byShard);
        var paths = new TreeMap<String,List<String>>();
        var bindings = new HashMap<io.github.rivomesh.cdc.routing.TargetLayout.Location,List<String>>();
        config.datasetRouting.bindings().forEach(b -> bindings.put(b.location(),b.path()));
        projection.outputs().forEach(o -> paths.put(o.table().id,bindings.get(o.location())));
        result.put("shardPaths",paths);
        if (complete && config.datasetRouting.conflict() == io.github.rivomesh.cdc.routing.DatasetRouting.Conflict.SOURCE) {
            long total = 0;
            for (var table : projection.sources()) {
                var state = journal.snapshot("source",table.id);
                if (state == null || !"COMPLETE".equals(state.state)) return result;
                total = Math.addExact(total,state.rows);
            }
            result.put("snapshotDifference",byShard.values().stream().reduce(0L,Math::addExact)-total);
        }
        return result;
    }
}
