package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.cdc.routing.*;
import java.sql.Connection;
import java.util.*;

/** Offline blue/green publication. Both jobs stay paused. The host atomically changes its active binding. */
public final class DatasetCutover {
    private DatasetCutover() {}
    public record Version(String pipeline, String fingerprint, RoutingPlan.Reference plan, String generation,
                          long sequence, String positionHash, long rows) {}
    @FunctionalInterface public interface Publication {
        /** Persist only if the active binding still matches expected. Repeated publication must be idempotent. */
        void compareAndSet(Version expected, Version replacement) throws Exception;
    }

    public static Version publish(PipelineConfig active, PipelineConfig staged, Publication publication) throws Exception {
        if (active.pipelineId.equals(staged.pipelineId)) throw new IllegalArgumentException("ROUTE_SHADOW_REQUIRED");
        try (var previous = new JdbcJournal(active.existingJournalSettings());
             var candidate = new JdbcJournal(staged.existingJournalSettings())) {
            return publish(active,previous,staged,candidate,publication);
        }
    }

    static Version publish(PipelineConfig active, JdbcJournal previous, PipelineConfig staged, JdbcJournal candidate,
                           Publication publication) throws Exception {
        var old = Objects.requireNonNull(active.datasetRouting);
        var next = Objects.requireNonNull(staged.datasetRouting);
        var prior = old.dataset();
        var updated = next.dataset();
        if (active.pipelineId.equals(staged.pipelineId) || !prior.id().equals(updated.id())
                || !active.effectiveSourceType().equals(staged.effectiveSourceType())
                || !Objects.equals(active.source.clusterId,staged.source.clusterId)
                || next.revision()!=Math.incrementExact(old.revision()) || prior.merge()!=updated.merge()
                || old.alignment()!=next.alignment() || !old.renames().equals(next.renames())
                || old.conflict()!=next.conflict() || !Objects.equals(old.decisionField(),next.decisionField())
                || prior.merge()==LogicalDataset.MergeMode.CHANGELOG
                || updated.inputs().size()<prior.inputs().size()
                || !updated.inputs().subList(0,prior.inputs().size()).equals(prior.inputs())
                || !updated.inputs().equals(prior.inputs()) && old.conflict()!=DatasetRouting.Conflict.SOURCE)
            throw new IllegalArgumentException("ROUTE_CUTOVER_CONFIG_SCOPE_CHANGED");
        try (var left = previous.connect(); var right = candidate.connect()) {
            left.setAutoCommit(false);
            right.setAutoCommit(false);
            try {
                var hashes = new HashSet<String>();
                var original = inspect(active,previous,left,prior,hashes,true);
                var replacement = inspect(staged,candidate,right,prior,hashes,false);
                if (!original.positionHash.equals(replacement.positionHash))
                    throw new IllegalStateException("ROUTE_CUTOVER_POSITION_CHANGED");
                if (!hashes.isEmpty()) throw new IllegalStateException("ROUTE_CUTOVER_ROWS_DIFFER");
                publication.compareAndSet(original,replacement);
                return replacement;
            } finally {
                try { right.rollback(); } finally { left.rollback(); }
            }
        }
    }

    private static Version inspect(PipelineConfig config, JdbcJournal journal, Connection lock, LogicalDataset prior,
                                   Set<String> hashes,boolean original) throws Exception {
        var state = journal.locked(lock);
        if (!"OPERATOR_PAUSED".equals(state.get("errorCode")) || !"PAUSED".equals(state.get("state"))
                || state.get("captured")==null || !config.pipelineId.equals(journal.settings.pipelineId))
            throw new IllegalStateException("ROUTE_CUTOVER_STOP_WORKER_REQUIRED");
        var fingerprint = config.fingerprint();
        long sequence = RouteCutover.requireDrained(journal,lock,state,fingerprint,config.subscribers());
        var projection = config.datasetRouting.compile(config,journal.currentSchemas(lock));
        for (var input : projection.sources()) {
            var snapshot = journal.snapshot(lock,"source",input.id,true);
            if (snapshot == null || !"COMPLETE".equals(snapshot.state) || snapshot.snapshotId == null)
                throw new IllegalStateException("ROUTE_CUTOVER_SNAPSHOT_INCOMPLETE");
            for (var target : config.targets) {
                var ack = journal.acknowledgedSnapshot(lock,target.id,input.id,"ROUTE_CUTOVER_RECEIPT_CHANGED");
                if (!snapshot.snapshotId.equals(ack))
                    throw new IllegalStateException("ROUTE_CUTOVER_RECEIPT_CHANGED");
            }
        }
        var generation = (String)state.get("generation");
        var kept = new HashSet<>(prior.inputs());
        var allowed = new HashSet<>(config.datasetRouting.dataset().inputs());
        var outputs = projection.outputs();
        long rows = 0;
        for (var target : config.targets) {
            if (target.providedFile()) throw new IllegalArgumentException("ROUTE_CUTOVER_PROFILE_UNSUPPORTED");
            try (var sink = JdbcSink.existing(config.targetSettings(target,generation))) {
                var receipt = sink.checkpoint();
                if (receipt.sequence!=sequence || receipt.skipOperation!=null || receipt.epoch>(long)state.get("epoch"))
                    throw new IllegalStateException("ROUTE_CUTOVER_RECEIPT_CHANGED");
                for (var output : outputs) {
                    if (!target.id.equals(output.location().targetId())) continue;
                    var table=output.table();
                    int source = prior.merge()==LogicalDataset.MergeMode.NONE ? -1 : table.column("_rm_source");
                    try (var scan=sink.validationRead(table,receipt,60000,4*1024*1024)) {
                        for (var page=scan.next(128); !page.isEmpty(); page=scan.next(128)) {
                            for (var row : page) {
                                if (++rows>1_000_000) throw new IllegalStateException("ROUTE_CUTOVER_REVIEW_LIMIT");
                                if (!output.location().equals(projection.destination(row.values)))
                                    throw new IllegalStateException("ROUTE_CUTOVER_WRONG_SHARD");
                                if (source>=0) {
                                    var input=Codec.decode(row.values.get(source).value,LogicalDataset.SourceSelection.class);
                                    if (!allowed.contains(input)) throw new IllegalStateException("ROUTE_INPUT_SET_CHANGED");
                                    if (!kept.contains(input)) continue;
                                }
                                String digest=Codec.sha256(JdbcNormalization.canonical(table,row.values));
                                if (!(original ? hashes.add(digest) : hashes.remove(digest)))
                                    throw new IllegalStateException("ROUTE_CUTOVER_ROWS_DIFFER");
                            }
                        }
                        scan.verify();
                    }
                }
            }
        }
        return new Version(config.pipelineId,fingerprint,projection.reference(),generation,sequence,
                Codec.sha256((String)state.get("captured")),rows);
    }
}
