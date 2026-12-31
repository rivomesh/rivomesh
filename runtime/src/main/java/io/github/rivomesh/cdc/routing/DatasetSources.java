package io.github.rivomesh.cdc.routing;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.SlotCaptureSource;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.api.TaskScope;
import io.github.rivomesh.cdc.*;
import java.sql.Connection;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/** Host-supplied, independently authorized source adapters share one fenced journal writer. */
public final class DatasetSources implements SourceAdapter {
    @FunctionalInterface public interface Factory {
        SourceAdapter open(String generation) throws Exception;
    }

    private record Member(String id, TableSchema original) {}
    private final Map<String,SourceAdapter> readers = new TreeMap<>();
    private final Map<String,Member> tables = new HashMap<>();
    private final Map<String,Map<String,String>> aliases = new TreeMap<>();
    private final String product;
    private final String group;
    private final LogicalDataset dataset;
    private static final String VECTOR = "DATASET_V1";

    public DatasetSources(PipelineConfig config, Map<String,Factory> factories, String generation) throws Exception {
        product = config.effectiveSourceType();
        dataset = config.datasetRouting.dataset();
        group = Codec.sha256(Codec.encode(dataset.inputs()));
        var ids = new TreeSet<String>();
        for (var input : dataset.inputs()) ids.add(input.sourceId());
        if (ids.size() < 2 || !ids.equals(factories.keySet()) || !ids.contains(config.source.clusterId))
            throw new IllegalArgumentException("ROUTE_SOURCE_GROUP_REQUIRED");
        try {
            for (String id : ids) {
                var reader = factories.get(id).open(generation);
                readers.put(id, reader);
                if (!product.equals(reader.type()) || !reader.hasRelationalSnapshot() || reader instanceof SlotCaptureSource)
                    throw new IllegalArgumentException("ROUTE_SOURCE_MODE_UNSUPPORTED");
                io.github.rivomesh.platform.ReplicationDirectory.validateTask(config,null,reader);
            }
        } catch (Exception failure) {
            try { close(); } catch (Exception cleanup) { failure.addSuppressed(cleanup); }
            throw failure;
        }
    }

    @Override public String type() { return product; }

    @Override public List<TableSchema> discover() throws Exception {
        var result = new ArrayList<TableSchema>();
        tables.clear();
        aliases.clear();
        var remaining = new HashSet<>(dataset.inputs());
        for (var member : readers.entrySet()) {
            var names = new HashMap<String,String>();
            aliases.put(member.getKey(),names);
            for (var table : member.getValue().discover()) {
                var input = new LogicalDataset.SourceSelection(member.getKey(),table.database,table.schema,table.name);
                if (!remaining.remove(input)) throw new IllegalStateException("ROUTE_INPUT_SET_CHANGED");
                var copy = Codec.decode(Codec.encode(table),TableSchema.class);
                copy.id = Codec.sha256(Codec.encode(input));
                if (tables.putIfAbsent(copy.id,new Member(member.getKey(),table)) != null
                        || names.putIfAbsent(table.id,copy.id) != null)
                    throw new IllegalStateException("ROUTE_INPUT_DUPLICATE");
                result.add(copy);
            }
        }
        if (!remaining.isEmpty()) throw new IllegalStateException("ROUTE_INPUT_SET_CHANGED");
        return result;
    }

    @Override public Snapshot snapshot(TableSchema table) throws Exception {
        var member = tables.get(table.id);
        if (member == null) throw new IllegalArgumentException("ROUTE_INPUT_SET_CHANGED");
        var snapshot = readers.get(member.id).snapshot(member.original);
        return new Snapshot() {
            public SourcePosition baseline() { return vector(Map.of(member.id, snapshot.baseline())); }
            public List<List<Cell>> next(int limit) throws Exception { return snapshot.next(limit); }
            public void close() throws Exception { snapshot.close(); }
        };
    }

    private SourcePosition vector(Map<String,SourcePosition> members) {
        var payload = new TreeMap<String,String>();
        members.forEach((id,position) -> payload.put(id,Codec.encode(position)));
        return new SourcePosition(1,VECTOR,group,payload);
    }

    private SourcePosition component(SourcePosition position, String id, boolean complete) {
        position.requireSupportedFormat();
        var values = position.getPayload();
        if (!VECTOR.equals(position.getSourceType()) || !group.equals(position.getSourceId())
                || !readers.keySet().containsAll(values.keySet()) || !values.containsKey(id)
                || complete && !values.keySet().equals(readers.keySet()))
            throw new IllegalStateException("ROUTE_SOURCE_POSITION_MISMATCH");
        var cursor = Codec.decode(values.get(id),SourcePosition.class);
        cursor.requireSupportedFormat();
        return cursor;
    }

    @Override public SourcePosition position() throws Exception {
        var cursors = new TreeMap<String,SourcePosition>();
        for (var member : readers.entrySet()) cursors.put(member.getKey(),member.getValue().position());
        return vector(cursors);
    }

    @Override public boolean includes(SourcePosition position, String transactionId) {
        int split = transactionId.indexOf('/');
        if (split < 1) throw new IllegalArgumentException("ROUTE_TRANSACTION_INVALID");
        String id = transactionId.substring(0,split);
        return readers.get(id).includes(component(position,id,false),transactionId.substring(split+1));
    }

    @Override public Stream stream(SourcePosition captured,Receiver receiver) throws Exception {
        var streams = new ArrayList<Stream>();
        var cursors = new TreeMap<String,SourcePosition>();
        for (var id : readers.keySet()) cursors.put(id,component(captured,id,true));
        var failure = new AtomicReference<Exception>();
        class Group implements Stream {
            final AtomicBoolean closed = new AtomicBoolean();
            synchronized void accept(String id,SourceTransaction original) throws Exception {
                if (closed.get() || failure.get()!=null) throw new IllegalStateException("ROUTE_SOURCE_GROUP_STOPPED");
                try {
                    original.validate();
                    if (original.kind != SourceTransaction.Kind.DATA) throw new IllegalStateException("ROUTE_DDL_REQUIRES_PLAN");
                    var old = cursors.get(id);
                    if (!old.getSourceId().equals(original.position.getSourceId())
                            || !old.getSourceType().equals(original.position.getSourceType()))
                        throw new IllegalStateException("ROUTE_SOURCE_POSITION_MISMATCH");
                    if (readers.get(id).includes(old,original.id)) return;
                    var tx = Codec.decode(Codec.encode(original),SourceTransaction.class);
                    tx.id = id + "/" + original.id;
                    for (var change : tx.changes) {
                        if (change.operation == Change.Operation.BARRIER) continue;
                        change.tableId = aliases.get(id).get(change.tableId);
                        if (change.tableId == null) throw new IllegalStateException("ROUTE_INPUT_SET_CHANGED");
                    }
                    var next = new TreeMap<>(cursors);
                    next.put(id,original.position);
                    tx.position = vector(next);
                    tx.validate();
                    receiver.committed(tx);
                    cursors.put(id,original.position);
                } catch (Exception problem) {
                    failure.compareAndSet(null,problem);
                    throw problem;
                }
            }
            public void check() throws Exception {
                if (failure.get()!=null) throw failure.get();
                try { for (var stream : streams) stream.check(); }
                catch (Exception problem) { failure.compareAndSet(null,problem); throw problem; }
            }
            public void close() throws Exception {
                if (!closed.compareAndSet(false,true)) return;
                receiver.cancelled();
                closeAll(streams);
            }
        }
        var groupStream = new Group();
        try {
            for (var member : readers.entrySet()) {
                String id = member.getKey();
                streams.add(member.getValue().stream(component(captured,id,true),tx -> groupStream.accept(id,tx)));
            }
            return groupStream;
        } catch (Exception problem) {
            try { groupStream.close(); } catch (Exception cleanup) { problem.addSuppressed(cleanup); }
            throw problem;
        }
    }

    private void validate(SourcePosition captured,List<SourcePosition> dependencies,boolean topology) throws Exception {
        for (var dependency : dependencies) {
            if (dependency.getPayload().isEmpty() || !readers.keySet().containsAll(dependency.getPayload().keySet()))
                throw new IllegalStateException("ROUTE_SOURCE_POSITION_MISMATCH");
        }
        for (var member : readers.entrySet()) {
            String id = member.getKey();
            var position = captured == null ? null : component(captured,id,true);
            var snapshots = dependencies.stream().filter(d -> d.getPayload().containsKey(id))
                    .map(d -> component(d,id,false)).toList();
            if (topology) member.getValue().checkTopology(position,snapshots);
            else member.getValue().validateFailover(position,snapshots);
        }
    }

    @Override public void checkTopology(SourcePosition captured,List<SourcePosition> snapshots) throws Exception {
        validate(captured,snapshots,true);
    }
    @Override public void validateFailover(SourcePosition captured,List<SourcePosition> snapshots) throws Exception {
        validate(captured,snapshots,false);
    }
    @Override public boolean requiresSeparateDestination(TaskScope.Target target) {
        return readers.values().stream().anyMatch(reader -> reader.requiresSeparateDestination(target));
    }
    @Override public void requireSeparateDatabase(String driver,String url,String username,String password) throws Exception {
        for (var reader : readers.values()) reader.requireSeparateDatabase(driver,url,username,password);
    }
    @Override public boolean verifySeparateJournalDatabase(Connection c,String driver,String url,String user,String pass)
            throws Exception {
        boolean verified = true;
        for (var reader : readers.values()) verified &= reader.verifySeparateJournalDatabase(c,driver,url,user,pass);
        return verified;
    }
    @Override public boolean verifySeparateDestinationDatabase(Connection c,String driver,String url,String user,String pass)
            throws Exception {
        boolean verified = true;
        for (var reader : readers.values()) verified &= reader.verifySeparateDestinationDatabase(c,driver,url,user,pass);
        return verified;
    }
    private static void closeAll(Collection<? extends AutoCloseable> resources) throws Exception {
        Exception first = null;
        for (var resource : resources) try { resource.close(); }
        catch (Exception problem) { if (first == null) first=problem; else first.addSuppressed(problem); }
        if (first != null) throw first;
    }
    @Override public void close() throws Exception { closeAll(readers.values()); }
}
