package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ReplicationProfile;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Db2LogReader.Lri;
import java.util.*;

/**
 * Incremental replay of one sealed, single-table db2ReadLog export. Both ends must
 * be quiescent. The SDK page manifest is independent of the formatted row stream.
 * Repacking pages during archive retrieval must not change transaction identities.
 */
public final class Db2ArchiveSource implements JournalBoundSource, ReplicationProfile.BoundCapture {
    public static final String ROUTE="DB2_READ_LOG_ARCHIVE_V1";
    private final Db2LogRange range;
    private final String schema;
    private final Map<String,SourcePosition> transactions = new HashMap<>();
    private final Map<SourcePosition,Integer> order = new HashMap<>();
    private volatile boolean closed;
    private String generation;

    /** Explicit, host-supplied input only. Never open a user-selected file or executable. */
    public static io.github.rivomesh.api.CaptureProvider provider(String cluster, String database,
            String chain, int space, int object, TableSchema table, String export, String manifest) {
        if (cluster.isBlank() || database.isBlank() || chain.isBlank()) throw invalid();
        var pinned=Codec.decode(Codec.encode(table),TableSchema.class);
        var identity=Codec.sha256(Codec.encode(List.of(cluster,chain)));
        return new io.github.rivomesh.api.CaptureProvider() {
            public Map<String,Factory> captureFactories() {
                return Map.of(ROUTE,context -> {
                    var source=context.settings();
                    if (!cluster.equals(source.clusterId()) || !database.equals(context.database())
                            || !source.namespaces().equals(List.of(pinned.database))
                            || !source.sourceTables().equals(Map.of(pinned.database,List.of(pinned.name)))
                            || context.maxRows()<1) throw invalid();
                    return new Db2ArchiveSource(database,identity,space,object,pinned,export,manifest,context.maxRows());
                });
            }
        };
    }

    private Db2ArchiveSource(String database, String logChain, int space, int object, TableSchema table,
                            String export, String manifest, int limit) throws Exception {
        if (logChain.isBlank() || export.length()>32*1024*1024 || manifest.length()>8192)
            throw invalid();
        var lines=export.lines().limit(10003).toList();
        if (lines.size()<3 || lines.size()>10002 || !"RANGE".equals(lines.getFirst())) throw invalid();
        var rows=lines.subList(1,lines.size()-1);
        var end=Lri.parse(lines.getLast());
        Lri next=null;
        int index=0;
        var pending=new HashSet<String>();
        var pages=manifest.lines().toList();
        if (pages.isEmpty() || pages.size()>64) throw invalid();
        for (String page:pages) {
            var fields=page.split(" ",-1);
            if (fields.length!=3 || !fields[2].matches("[1-9][0-9]{0,4}")) throw invalid();
            var first=Lri.parse(fields[0]);
            var last=Lri.parse(fields[1]);
            int count=Integer.parseInt(fields[2]);
            if ((next!=null && !next.equals(first)) || first.compareTo(last)>=0
                    || index+count>rows.size() || !rows.get(index).startsWith(first+" ")) throw invalid();
            for (int i=0;i<count;i++) {
                var record=rows.get(index++).split(" ",4);
                if (record.length!=4 || Lri.parse(record[0]).compareTo(last)>=0) throw invalid();
                if ("004e".equals(record[2])) pending.add(record[1]);
                else if ("0043".equals(record[2])) {
                    if (!pending.contains(record[1])) throw invalid();
                } else if (!pending.remove(record[1])) throw invalid();
            }
            next=last;
        }
        if (index!=rows.size() || !end.equals(next) || !pending.isEmpty()) throw invalid();
        schema=Codec.encode(table);
        var start=Lri.parse(rows.getFirst().split(" ",2)[0]);
        // Bind the complete sealed input, including its independent end, but not page splits.
        String identity=Codec.sha256(Codec.encode(List.of(logChain,lines)));
        range=new Db2LogRange(database,identity,space,object,table,start,end,index,rows);
        order.put(range.baseline(),0);
        range.read(null,tx -> {
            if (tx.changes.size()>limit) throw invalid();
            transactions.put(tx.id,tx.position);
            order.put(tx.position,order.size());
        });
    }

    private static IllegalArgumentException invalid() { return new IllegalArgumentException("DB2_ARCHIVE_INVALID"); }
    private void active() { if (closed) throw new IllegalStateException("DB2_ARCHIVE_CLOSED"); }
    private int rank(SourcePosition p) {
        active();
        var result=order.get(p);
        if (result==null) throw new IllegalArgumentException("DB2_SOURCE_POSITION_CHANGED");
        return result;
    }

    public String type() { return "IBM_DB2"; }
    public String captureRouteId() { return ROUTE; }
    public boolean hasRelationalSnapshot() { return false; }
    public List<TableSchema> discover() { active(); return List.of(Codec.decode(schema,TableSchema.class)); }
    public SourcePosition position() { active(); return range.baseline(); }
    public Snapshot snapshot(TableSchema table) {
        if (!schema.equals(Codec.encode(table))) throw invalid();
        return Snapshot.positionOnly(position());
    }
    public void validateCheckpoint(SourcePosition p) { rank(p); }
    public void checkTopology(SourcePosition p,List<SourcePosition> dependencies) {
        active();
        if (p!=null) validateCheckpoint(p);
        dependencies.forEach(this::validateCheckpoint);
    }
    public void validateFailover(SourcePosition p,List<SourcePosition> dependencies) { checkTopology(p,dependencies); }
    public boolean covers(SourcePosition p,SourcePosition required) { return rank(p)>=rank(required); }
    public boolean includes(SourcePosition p,String id) {
        int current=rank(p);
        var commit=transactions.get(id);
        return commit!=null && current>=rank(commit);
    }
    public void requireSeparateDatabase(String driver,String url,String username,String password) {
        // The sealed export has no live JDBC connection or feedback path.
    }
    public synchronized void bindGeneration(String value) {
        active();
        if (value==null || value.isBlank() || (generation!=null && !generation.equals(value)))
            throw new IllegalStateException("STREAM_GENERATION_MISMATCH");
        generation=value;
    }
    public synchronized Stream stream(SourcePosition saved,Receiver receiver) {
        validateCheckpoint(saved);
        if (generation==null) throw new IllegalStateException("STREAM_GENERATION_MISMATCH");
        String epoch=generation;
        return new Stream() {
            private volatile boolean stopped;
            private boolean consumed;
            public void check() throws Exception {
                active();
                if (stopped) throw new IllegalStateException("DB2_REOPEN_REQUIRED");
                if (consumed) return;
                consumed=true;
                try {
                    range.read(saved,tx -> {
                        active();
                        if (stopped) throw new IllegalStateException("DB2_ARCHIVE_CLOSED");
                        tx.streamGeneration=epoch;
                        receiver.committed(tx);
                    });
                } catch (Exception failure) {
                    stopped=true;
                    throw failure;
                }
            }
            public void close() { stopped=true; }
        };
    }
    public void close() { closed=true; }
}
