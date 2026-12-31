package io.github.rivomesh.cdc;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.routing.DatasetProjection;
import io.github.rivomesh.cdc.routing.DatasetRouting;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.util.*;

/** Keyed candidates live in the same fenced transaction as the normalized event and its sequence. */
public final class DatasetIndex {
    private record Candidate(TableSchema table, List<Cell> row, long bytes) {}
    private final JdbcJournal journal;
    private final DatasetProjection projection;
    private final String pipeline;
    private final String relation;
    private final boolean global;
    private final Map<String,TableSchema> keys = new HashMap<>();
    private final JdbcNormalization normalization;

    public DatasetIndex(JdbcJournal journal, DatasetProjection projection) {
        this.journal = journal;
        this.projection = projection;
        pipeline = journal.settings.pipelineId;
        relation = journal.table("identity");
        global = projection.routing().conflict() != DatasetRouting.Conflict.SOURCE;
        normalization = new JdbcNormalization(journal,this);
        for (var table : projection.sources()) {
            var key = new TableSchema();
            for (var name : table.primaryKey) key.columns.add(table.columns.get(table.column(name)));
            keys.put(table.id,key);
        }
    }

    public void seed(Journal.Lease lease, Map<String,Journal.SnapshotState> snapshots, SnapshotDispatcher.Health health)
            throws Exception {
        for (var table : projection.sources()) {
            var saved = snapshots.get(table.id);
            // Collection changes retention only. The original generation and cursor must still match.
            var current = journal.snapshot(saved.scope,table.id);
            if (current == null || !current.snapshotId.equals(saved.snapshotId) || current.rows != saved.rows
                    || current.nextPart != saved.nextPart || current.columnCount != saved.columnCount
                    || !Codec.encode(current.baseline).equals(Codec.encode(saved.baseline)))
                throw new IllegalStateException("SNAPSHOT_MANIFEST_CHANGED");
            while (!normalization.seed(lease,table,current)) health.check();
        }
    }

    public SourceTransaction normalize(Journal.Lease lease, Journal.Record record, Map<String,TableSchema> schemas,
                                       Map<String,SourcePosition> baselines, NormalizedJournal.BaselineFilter filter)
            throws Exception {
        return normalization.normalize(lease,record,schemas,baselines,filter);
    }

    private String key(TableSchema table, List<Cell> row) {
        if (row == null || row.size() != table.columns.size()) throw new IllegalArgumentException("ROW_WIDTH_INVALID");
        var values = new ArrayList<Cell>();
        for (var name : table.primaryKey) {
            var value = row.get(table.column(name));
            if (!value.present || value.value == null) throw new IllegalArgumentException("ROUTE_KEY_MISSING");
            values.add(value);
        }
        return Codec.sha256(JdbcNormalization.canonical(keys.get(table.id),values));
    }

    private Candidate read(Connection conn, TableSchema table, String id) throws Exception {
        try (var query = conn.prepareStatement("SELECT payload,row_hash,payload_bytes FROM " + relation
                + " WHERE pipeline_id=? AND table_id=? AND row_id=?")) {
            query.setString(1,pipeline);
            query.setString(2,table.id);
            query.setString(3,id);
            try (var result = query.executeQuery()) {
                if (!result.next()) return null;
                String data = result.getString(1);
                var row = List.of(Codec.decode(data,Cell[].class));
                if (!Codec.sha256(data).equals(result.getString(2)) || !id.equals(key(table,row)))
                    throw new IllegalStateException("ROUTE_INDEX_CORRUPT");
                return new Candidate(table,row,result.getLong(3));
            }
        }
    }

    private Candidate winner(Connection conn, String id) throws Exception {
        Candidate best = null;
        for (var source : projection.sources()) {
            var candidate = read(conn,source,id);
            if (candidate != null && projection.outranks(source.id,candidate.row,
                    best == null ? null : best.table.id,best == null ? null : best.row)) best = candidate;
        }
        return best;
    }

    public List<List<Cell>> visible(Journal.Lease lease, TableSchema table, List<List<Cell>> rows) throws Exception {
        if (!global) return rows;
        var selected = new ArrayList<List<Cell>>();
        try (var conn = journal.connect()) {
            conn.setAutoCommit(false);
            var job = journal.fence(conn,lease);
            if ((long)job.get("normalized") != 0) throw new IllegalStateException("ROUTE_INDEX_BOUNDARY_INVALID");
            for (var row : rows) {
                var current = winner(conn,key(table,row));
                if (current == null) throw new IllegalStateException("ROUTE_INDEX_MISSING");
                if (current.table.id.equals(table.id)) selected.add(row);
            }
            conn.commit();
        }
        return selected;
    }

    long insert(Connection conn, TableSchema table, List<Cell> row) throws Exception {
        JdbcNormalization.canonical(table,row);
        String id = key(table,row);
        String data = Codec.encode(row);
        long size = data.getBytes(StandardCharsets.UTF_8).length;
        JdbcJournal.execute(conn,"INSERT INTO " + relation
                + " (pipeline_id,table_id,row_id,row_hash,payload,payload_bytes) VALUES (?,?,?,?,?,?)",
                pipeline,table.id,id,Codec.sha256(data),data,size);
        if (global) winner(conn,id);
        return size;
    }

    long apply(Connection conn, TableSchema table, Change change, List<Change> events) throws Exception {
        if (change.operation == Change.Operation.TRUNCATE) throw new IllegalStateException("ROUTE_DDL_REQUIRES_PLAN");
        String old = change.before == null ? null : key(table,change.before);
        String next = change.after == null ? null : key(table,change.after);
        var prior = new LinkedHashMap<String,Candidate>();
        if (global) {
            if (old != null) prior.put(old,winner(conn,old));
            if (next != null && !next.equals(old)) prior.put(next,winner(conn,next));
        }
        long delta = 0;
        if (old != null) {
            var original = read(conn,table,old);
            if (original == null) throw new IllegalStateException("ROUTE_INDEX_MISSING");
            for (int i=0; i<change.before.size(); i++)
                if (!change.before.get(i).present) change.before.set(i,original.row.get(i));
            if (!JdbcNormalization.canonical(table,change.before).equals(JdbcNormalization.canonical(table,original.row)))
                throw new IllegalStateException("ROUTE_INDEX_STALE");
            change.before = original.row;
            if (JdbcJournal.execute(conn,"DELETE FROM " + relation + " WHERE pipeline_id=? AND table_id=? AND row_id=?",
                    pipeline,table.id,old) != 1) throw new IllegalStateException("ROUTE_INDEX_MISSING");
            delta = -original.bytes;
        }
        if (next != null) delta = Math.addExact(delta,insert(conn,table,change.after));
        if (!global) events.add(change);
        for (var entry : prior.entrySet()) {
            var previous = entry.getValue();
            var current = winner(conn,entry.getKey());
            if (Objects.equals(previous,current)) continue;
            String event = Codec.sha256(Codec.encode(List.of(change.eventId,entry.getKey())));
            if (previous != null) events.add(mutation(previous,event,true));
            if (current != null) events.add(mutation(current,event,false));
        }
        return delta;
    }

    private static Change mutation(Candidate candidate, String event, boolean delete) {
        var out = new Change();
        out.tableId = candidate.table.id;
        out.schemaVersion = candidate.table.version;
        out.operation = delete ? Change.Operation.DELETE : Change.Operation.INSERT;
        out.eventId = event + (delete ? "-old" : "-new");
        if (delete) out.before = candidate.row;
        else out.after = candidate.row;
        return out;
    }
}
