package io.github.rivomesh.cdc.routing;

import io.github.rivomesh.cdc.*;
import io.github.rivomesh.cdc.routing.DatasetProjection.Output;
import java.util.*;

/** A source commit is acknowledged only after every destination has a matching durable receipt. */
public final class DatasetDispatcher {
    private final DatasetProjection projection;
    private final JdbcJournal journal;
    private final DatasetIndex index;
    private final Journal.Lease lease;
    private final Map<String,SinkAdapter> sinks;
    private final SnapshotDispatcher.Health health;

    public DatasetDispatcher(DatasetProjection projection, JdbcJournal journal, Journal.Lease lease,
                             Map<String,SinkAdapter> sinks, SnapshotDispatcher.Health health) {
        this.projection = projection;
        this.journal = journal;
        index = projection.routing().indexed() ? new DatasetIndex(journal,projection) : null;
        this.lease = lease;
        this.sinks = new TreeMap<>(sinks);
        this.health = health;
        var ids = new HashSet<String>();
        for (var output : projection.outputs()) ids.add(output.location().targetId());
        if (!ids.equals(sinks.keySet()) || sinks.entrySet().stream().anyMatch(e -> !e.getValue().id().equals(e.getKey())))
            throw new IllegalArgumentException("ROUTE_TARGET_SET_MISMATCH");
    }

    private final class Snapshot {
        final TableSchema table;
        final SinkAdapter sink;
        final Journal.SnapshotState state = new Journal.SnapshotState();
        final SinkAdapter.SnapshotCheckpoint prior;

        Snapshot(Output output, String batch) throws Exception {
            table = output.table();
            sink = sinks.get(output.location().targetId());
            state.scope = "source";
            state.tableId = table.id;
            state.snapshotId = Codec.sha256(batch + table.id).substring(0, 36);
            state.state = "COMPLETE";
            state.schemaVersion = table.version;
            state.columnCount = table.columns.size();
            sink.prepare(lease.epoch, table);
            prior = sink.beginSnapshot(lease.epoch, table, state);
            if (prior == null || !state.snapshotId.equals(prior.snapshotId) || prior.nextPart < 0 || prior.rows < 0
                    || !"BUILDING".equals(prior.state) && !"COMPLETE".equals(prior.state))
                throw new IllegalStateException("SNAPSHOT_CHECKPOINT_INVALID");
        }

        void append(List<List<Cell>> rows) throws Exception {
            var chunk = new Journal.SnapshotPart();
            chunk.part = state.nextPart++;
            chunk.rows = rows;
            state.rows = Math.addExact(state.rows, rows.size());
            if (chunk.part >= prior.nextPart) sink.snapshotPart(lease.epoch, table, state.snapshotId, chunk);
            if (state.nextPart == prior.nextPart && state.rows != prior.rows)
                throw new IllegalStateException("SNAPSHOT_MANIFEST_MISMATCH");
        }

        void finish(boolean complete) throws Exception {
            if (complete) {
                state.rows = prior.rows;
                state.nextPart = prior.nextPart;
            }
            if (state.nextPart < prior.nextPart) throw new IllegalStateException("SNAPSHOT_CHECKPOINT_INVALID");
            sink.finishSnapshot(lease.epoch, table, state);
        }
    }

    public void snapshot(Map<String,Journal.SnapshotState> snapshots) throws Exception {
        var manifests = new ArrayList<Journal.SnapshotState>();
        var identity = new ArrayList<Object>();
        identity.add(projection.reference());
        for (var source : projection.sources()) {
            var state = snapshots.get(source.id);
            if (state == null || !source.id.equals(state.tableId) || !"COMPLETE".equals(state.state)
                    || state.schemaVersion != source.version || state.nextPart < 0 || state.rows < 0)
                throw new IllegalStateException("SNAPSHOT_MANIFEST_MISMATCH");
            manifests.add(state);
            identity.add(List.of(source.id, state.snapshotId, state.nextPart, state.rows));
        }
        if (snapshots.size() != manifests.size()) throw new IllegalStateException("ROUTE_INPUT_SET_CHANGED");
        if (index != null) index.seed(lease,snapshots,health);
        String batch = Codec.sha256(Codec.encode(identity));
        var writers = new LinkedHashMap<Output,Snapshot>();
        for (var sink : sinks.values()) sink.activate(lease.epoch);
        for (var output : projection.outputs()) {
            health.check();
            writers.put(output, new Snapshot(output, batch));
        }
        // After journal collection, only manifests and completed physical receipts remain.
        boolean complete = writers.values().stream().allMatch(w -> "COMPLETE".equals(w.prior.state));
        if (!complete) {
            for (int n = 0; n < manifests.size(); n++) {
                var manifest = manifests.get(n);
                var source = projection.sources().get(n);
                long count = 0;
                for (int i = 0; i < manifest.nextPart; i++) {
                    health.check();
                    var part = journal.snapshotParts(manifest.scope, manifest.tableId, manifest.snapshotId, i, 1).getFirst();
                    if (part.part != i) throw new IllegalStateException("SNAPSHOT_PART_GAP");
                    var split = new LinkedHashMap<Output,List<List<Cell>>>();
                    var visible = index == null ? part.rows : index.visible(lease,source,part.rows);
                    count += part.rows.size() - visible.size();
                    for (var row : visible) {
                        String event = Codec.sha256(Codec.encode(List.of(manifest.tableId, manifest.snapshotId, count++)));
                        var projected = projection.project(manifest.tableId, row, event, Change.Operation.SNAPSHOT);
                        split.computeIfAbsent(projected.output(), ignored -> new ArrayList<>()).add(projected.image());
                    }
                    for (var entry : split.entrySet()) writers.get(entry.getKey()).append(entry.getValue());
                }
                if (manifest.rows != count) throw new IllegalStateException("SNAPSHOT_MANIFEST_MISMATCH");
            }
        }
        for (var writer : writers.values()) {
            health.check();
            writer.finish(complete);
        }
        for (var sink : sinks.values())
            for (var manifest : manifests) journal.acknowledgeSnapshot(lease, sink.id(), manifest);
    }

    public SourceTransaction normalize(Journal.Record record, Map<String,TableSchema> schemas,
                                       Map<String,io.github.rivomesh.api.SourcePosition> baselines,
                                       NormalizedJournal.BaselineFilter filter) throws Exception {
        return index == null ? journal.normalize(lease, record, schemas, baselines, filter)
                : index.normalize(lease,record,schemas,baselines,filter);
    }

    public int drain(int limit, FanoutDispatcher.Transformer normalizer) throws Exception {
        health.check();
        var subs = journal.subscriptions();
        if (subs.size() != sinks.size() || subs.stream().anyMatch(s -> !sinks.containsKey(s.id)))
            throw new IllegalStateException("ROUTE_TARGET_SET_MISMATCH");
        if (subs.stream().anyMatch(s -> !"RUNNING".equals(s.state))) return 0;
        var lagging = Collections.min(subs, Comparator.comparingLong(s -> s.acknowledged));
        var receipts = new HashMap<String,SinkAdapter.Checkpoint>();
        for (var sub : subs) {
            var cp = sinks.get(sub.id).activate(lease.epoch);
            if (cp.sequence < sub.acknowledged || cp.sequence > Math.addExact(lagging.acknowledged, 1)
                    || cp.skipOperation != null) throw new IllegalStateException("SINK_JOURNAL_CHECKPOINT_DIVERGED");
            receipts.put(sub.id, cp);
        }
        var records = journal.read(lagging.id, limit);
        if (records.isEmpty() && receipts.values().stream().anyMatch(cp -> cp.sequence > lagging.acknowledged))
            throw new IllegalStateException("COMMITTED_SINK_HISTORY_MISSING");
        long expected = lagging.acknowledged;
        for (var record : records) {
            health.check();
            if (record.sequence != ++expected) throw new IllegalStateException("JOURNAL_SEQUENCE_GAP");
            var children = projection.transactions(normalizer.normalize(record));
            // Check *all* uncertain commits before submitting any new writes.
            for (var entry : receipts.entrySet())
                if (entry.getValue().sequence == record.sequence)
                    entry.getValue().requireTransaction(record.sequence, children.get(entry.getKey()));
            for (var sink : sinks.values()) {
                if (receipts.get(sink.id()).sequence == record.sequence) continue;
                sink.apply(lease.epoch, record.sequence, children.get(sink.id()));
            }
            for (var sub : subs) {
                if (sub.acknowledged >= record.sequence) continue;
                if (receipts.get(sub.id).sequence == record.sequence || children.get(sub.id).changes.isEmpty())
                    journal.acknowledge(lease, sub.id, record.sequence);
                else journal.acknowledgeApplied(lease, sub.id, record.sequence);
            }
        }
        return records.size();
    }
}
