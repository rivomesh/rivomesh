package io.github.rivomesh.cdc;

import java.util.*;

/** Ordered full-image delivery for dedicated, single-writer native replicas. */
public final class KeyedPublication {
    private final Map<String,TableSchema> schemas = new HashMap<>();

    public void register(TableSchema schema) {
        schemas.put(schema.id,schema);
    }

    public record Row(TableSchema schema, List<Cell> key, List<Cell> image) {}
    @FunctionalInterface public interface Publish {
        void write(String digest,List<Row> rows) throws Exception;
    }

    public void apply(PublicationStore store,long epoch,long sequence,SourceTransaction tx,Publish publish) throws Exception {
        store.check(epoch);
        tx.validate();
        var checkpoint=store.checkpoint();
        if(sequence==checkpoint.sequence){
            checkpoint.requireTransaction(sequence,tx);
            return;
        }
        if(sequence!=checkpoint.sequence+1)throw new IllegalStateException("NATIVE_SEQUENCE_GAP");
        if(tx.kind!=SourceTransaction.Kind.DATA && tx.kind!=SourceTransaction.Kind.BARRIER)
            throw new IllegalArgumentException("NATIVE_DATA_REQUIRED");
        var rows=new LinkedHashMap<String,Row>();
        for(var change:tx.changes){
            if(change.operation==Change.Operation.BARRIER)continue;
            var schema=schemas.get(change.tableId);
            if(schema==null||schema.version!=change.schemaVersion||schema.primaryKey.isEmpty())
                throw new IllegalArgumentException("NATIVE_PREPARED_KEY_REQUIRED");
            var cp=store.snapshot(schema.id);
            if(cp==null||!"COMPLETE".equals(cp.state))throw new IllegalStateException("NATIVE_BASELINE_REQUIRED");
            switch(change.operation){
                case UPDATE, DELETE -> add(rows,schema,change.before,true);
                case INSERT -> { }
                default -> throw new IllegalArgumentException("NATIVE_DATA_REQUIRED");
            }
            if(change.operation!=Change.Operation.DELETE)add(rows,schema,change.after,false);
        }
        var digest=Codec.sha256(Codec.encode(tx));
        if(!rows.isEmpty())publish.write(digest,List.copyOf(rows.values()));
        store.check(epoch);
        store.committed(epoch,sequence,tx.id,digest);
    }

    private static void add(Map<String,Row> rows,TableSchema schema,List<Cell> image,boolean delete){
        if(image==null||image.size()!=schema.columns.size())throw new IllegalArgumentException("NATIVE_ROW_WIDTH");
        var key=schema.primaryKey.stream().map(name->image.get(schema.column(name))).toList();
        if(key.stream().anyMatch(c->!c.present||c.value==null)||!delete&&image.stream().anyMatch(c->!c.present))
            throw new IllegalArgumentException("NATIVE_FULL_IMAGE_REQUIRED");
        rows.put(Codec.encode(List.of(schema.id,key)),new Row(schema,key,delete?null:image));
    }
}
