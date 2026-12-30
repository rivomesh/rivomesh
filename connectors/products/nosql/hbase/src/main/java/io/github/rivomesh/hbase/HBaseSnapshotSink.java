package io.github.rivomesh.hbase;

import io.github.rivomesh.api.NativeSnapshotProvider.SinkSettings;
import io.github.rivomesh.cdc.*;
import java.util.*;

/** Immutable, generation-scoped rows. Readers consume only snapshots with a seal. */
final class HBaseSnapshotSink implements SinkAdapter {
    private final HBaseSnapshotProvider provider;
    private final SinkSettings settings;
    private final PublicationStore store;
    private final HBaseRest rest;
    private final KeyedPublication nativeChanges=new KeyedPublication();
    private final String root;
    private final Map<String,TableSchema> tables=new HashMap<>();
    private final Map<String,String> prepared=new HashMap<>();

    HBaseSnapshotSink(HBaseSnapshotProvider provider,SinkSettings settings,PublicationStore store)throws Exception {
        this.provider=provider;
        this.settings=settings;
        this.store=store;
        var login=settings.login();
        rest=new HBaseRest(login.endpoint(),login.username(),login.credential());
        root=Codec.sha256(Codec.encode(List.of(settings.incremental()?provider.sinkChangeProtocol():"HBASE_MANIFEST_V1",store.pipelineId(),store.generation(),
                id(),settings.fingerprint(),settings.mappings(),HBaseRest.endpoint(login.endpoint()).toString())));
    }

    static void checkFamily(HBaseRest rest,String name)throws Exception {
        var families=rest.get("/"+name+"/schema",262144).path("ColumnSchema");
        if(families.size()!=1 || !"rm".equals(families.path(0).path("name").asText())
                || !Integer.toString(Integer.MAX_VALUE).equals(families.path(0).path("TTL").asText("2147483647")))
            throw new IllegalStateException("HBASE_TARGET_FAMILY_REQUIRED");
    }

    @Override public String id(){return settings.subscriptionId();}
    @Override public boolean includes(TableSchema table){return settings.mappings().containsKey(table.database);}
    @Override public Consistency consistency(){return Consistency.BATCH_PUBLICATION;}
    @Override public Checkpoint checkpoint()throws Exception{return store.checkpoint();}
    @Override public Checkpoint activate(long epoch)throws Exception{
        var cp=store.activate(epoch);
        if(cp.sequence!=0 && !settings.incremental())throw new IllegalStateException("HBASE_TARGET_SNAPSHOT_ONLY");
        store.identity(epoch,root);
        return cp;
    }
    @Override public void prepare(long epoch,TableSchema table)throws Exception{
        store.check(epoch);
        String name=provider.outputName(settings,table);
        if(HBaseCellDelivery.nativeTable(table)){
            HBaseCellDelivery.send(rest,table,name,List.of());
            nativeChanges.register(table);
            prepared.put(table.id,Codec.sha256(Codec.encode(table)));
            tables.put(table.id,table);
            if(!store.schemaPrepared(table))store.schemaPrepared(epoch,table);
            return;
        }
        checkFamily(rest,name);
        String path="/"+name;
        String binding=Codec.sha256(Codec.encode(table));
        String owner="rm-"+root+"-"+Codec.sha256(table.id);
        rest.publish(path,owner+"-schema",Codec.encode(table));
        prepared.put(table.id,binding);
        tables.put(table.id,Codec.JSON.readValue(Codec.encode(table),TableSchema.class));
        if(!store.schemaPrepared(table))store.schemaPrepared(epoch,table);
    }
    private String path(long epoch,TableSchema table)throws Exception{
        store.check(epoch);
        if(!Codec.sha256(Codec.encode(table)).equals(prepared.get(table.id)))
            throw new IllegalStateException("HBASE_TARGET_SCHEMA_CHANGED");
        return "/"+provider.outputName(settings,table);
    }
    private String prefix(TableSchema table,String snapshot){
        return "rm-"+root+"-"+Codec.sha256(table.id)+"-"+Codec.sha256(snapshot);
    }
    private void requireManifest(TableSchema table,Journal.SnapshotState snapshot){
        if(snapshot.snapshotId==null || !table.id.equals(snapshot.tableId) || table.version!=snapshot.schemaVersion)
            throw new IllegalStateException("HBASE_TARGET_MANIFEST_CHANGED");
    }
    @Override public SnapshotCheckpoint beginSnapshot(long epoch,TableSchema table,Journal.SnapshotState snapshot)throws Exception{
        path(epoch,table);
        requireManifest(table,snapshot);
        if(store.snapshot(table.id)==null)store.begin(epoch,table,snapshot);
        var cp=store.snapshot(table.id);
        if(!snapshot.snapshotId.equals(cp.snapshotId))throw new IllegalStateException("HBASE_TARGET_MANIFEST_CHANGED");
        return cp;
    }
    @Override public void snapshotPart(long epoch,TableSchema table,String snapshot,Journal.SnapshotPart part)throws Exception{
        String path=path(epoch,table);
        var cp=store.snapshot(table.id);
        if(cp==null || !snapshot.equals(cp.snapshotId) || !"BUILDING".equals(cp.state)
                || part==null || part.rows==null || part.rows.isEmpty() || part.part!=cp.nextPart)
            throw new IllegalStateException("HBASE_TARGET_PART_INVALID");
        if(HBaseCellDelivery.nativeTable(table)){
            HBaseCellDelivery.send(rest,table,path.substring(1),part.rows);
            store.part(epoch,table,snapshot,part.part,part.rows.size(),Codec.sha256(Codec.encode(part.rows)));
            return;
        }
        String key=prefix(table,snapshot)+"-"+part.part;
        for(int i=0;i<part.rows.size();i++){
            var row=part.rows.get(i);
            if(row.size()!=table.columns.size() || row.stream().anyMatch(c->c==null || !c.present))
                throw new IllegalArgumentException("HBASE_TARGET_ROW_INVALID");
            store.check(epoch);
            if(settings.incremental()){
                String pk=HBaseRowVersions.key(table,row);
                rest.publish(path,prefix(table,snapshot)+"-live-"+pk,Codec.encode(row));
            }
            rest.publish(path,key+"-"+i,Codec.encode(row));
        }
        String hash=Codec.sha256(Codec.encode(part.rows));
        rest.publish(path,key+"-receipt",Codec.encode(Map.of("rows",part.rows.size(),"hash",hash)));
        store.part(epoch,table,snapshot,part.part,part.rows.size(),hash);
    }
    private byte[] published(String path,String key)throws Exception{
        var rows=rest.get(path+"/"+key,524288).path("Row");
        var cells=rows.path(0).path("Cell");
        String encoded=Base64.getEncoder().encodeToString(key.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        if(rows.size()!=1 || !encoded.equals(rows.path(0).path("key").asText()) || cells.size()!=1
                || !"cm06ZGF0YQ==".equals(cells.path(0).path("column").asText())
                || !cells.path(0).path("$").isTextual())
            throw new IllegalStateException("HBASE_TARGET_CONTENT_CHANGED");
        return Base64.getDecoder().decode(cells.path(0).path("$").textValue());
    }
    private void verifyParts(long epoch,String path,String prefix,SnapshotCheckpoint cp)throws Exception{
        long total=0;
        for(int part=0;part<cp.nextPart;part++){
            store.check(epoch);
            String key=prefix+"-"+part;
            var receipt=Codec.JSON.readTree(published(path,key+"-receipt"));
            int count=receipt.path("rows").asInt();
            if(count<=0 || count>cp.rows-total)throw new IllegalStateException("HBASE_TARGET_MANIFEST_CHANGED");
            var digest=java.security.MessageDigest.getInstance("SHA-256");
            digest.update((byte)'[');
            for(int i=0;i<count;i++){
                store.check(epoch);
                if(i>0)digest.update((byte)',');
                digest.update(published(path,key+"-"+i));
            }
            digest.update((byte)']');
            if(!HexFormat.of().formatHex(digest.digest()).equals(receipt.path("hash").asText()))
                throw new IllegalStateException("HBASE_TARGET_CONTENT_CHANGED");
            total+=count;
        }
        if(total!=cp.rows)throw new IllegalStateException("HBASE_TARGET_MANIFEST_CHANGED");
    }
    @Override public void finishSnapshot(long epoch,TableSchema table,Journal.SnapshotState snapshot)throws Exception{
        String path=path(epoch,table);
        requireManifest(table,snapshot);
        var cp=store.snapshot(table.id);
        if(cp==null || !snapshot.snapshotId.equals(cp.snapshotId) || cp.rows!=snapshot.rows || cp.nextPart!=snapshot.nextPart)
            throw new IllegalStateException("HBASE_TARGET_MANIFEST_CHANGED");
        if(HBaseCellDelivery.nativeTable(table)){
            HBaseCellDelivery.send(rest,table,path.substring(1),List.of());
            store.finish(epoch,table,snapshot);
            return;
        }
        checkFamily(rest,path.substring(1));
        store.check(epoch);
        if(!prepared.get(table.id).equals(Codec.sha256(published(path,"rm-"+root+"-"+Codec.sha256(table.id)+"-schema"))))
            throw new IllegalStateException("HBASE_TARGET_SCHEMA_CHANGED");
        verifyParts(epoch,path,prefix(table,snapshot.snapshotId),cp);
        store.check(epoch);
        rest.publish(path,prefix(table,snapshot.snapshotId)+"-seal",Codec.encode(Map.of(
                "rows",cp.rows,"parts",cp.nextPart,"schema",prepared.get(table.id))));
        store.finish(epoch,table,snapshot);
    }
    @Override public void apply(long epoch,long sequence,SourceTransaction tx)throws Exception{
        if(!settings.incremental())throw new UnsupportedOperationException("HBASE_TARGET_SNAPSHOT_ONLY");
        store.check(epoch);
        var cp=store.checkpoint();
        if(sequence==cp.sequence && sequence>0){cp.requireTransaction(sequence,tx);return;}
        if(sequence<=0 || sequence!=cp.sequence+1)throw new IllegalStateException("PUBLICATION_SEQUENCE_GAP");
        if(tables.values().stream().anyMatch(HBaseCellDelivery::nativeTable)){
            nativeChanges.apply(store,epoch,sequence,tx,(digest,rows)->{
                if(rows.size()!=1 || tx.changes.size()!=1 || tx.changes.getFirst().operation!=Change.Operation.INSERT)
                    throw HBaseCellDelivery.invalid();
                var row=rows.getFirst();
                HBaseCellDelivery.send(rest,row.schema(),path(epoch,row.schema()).substring(1),List.of(row.image()));
            });
            return;
        }
        var versions=HBaseRowVersions.project(tx,tables);
        String hash=Codec.sha256(Codec.encode(tx));
        Map<String,String> paths=new TreeMap<>();
        Map<String,String> prefixes=new HashMap<>();
        for(var version:versions){
            if(paths.containsKey(version.table()))continue;
            var table=tables.get(version.table());
            String path=path(epoch,table);
            var snapshot=store.snapshot(table.id);
            if(snapshot==null || !"COMPLETE".equals(snapshot.state))
                throw new IllegalStateException("HBASE_TARGET_SNAPSHOT_INCOMPLETE");
            var seal=Codec.JSON.readTree(published(path,prefix(table,snapshot.snapshotId)+"-seal"));
            if(!prepared.get(table.id).equals(seal.path("schema").asText()))
                throw new IllegalStateException("HBASE_TARGET_SCHEMA_CHANGED");
            prefixes.put(table.id,prefix(table,snapshot.snapshotId));
            paths.put(table.id,path);
        }
        if(!paths.isEmpty()){
            String coordinator=paths.values().iterator().next();
            String batch="rm-"+root+"-tx-"+String.format(Locale.ROOT,"%020d",sequence);
            String seal=batch+"-seal";
            store.check(epoch);
            rest.publish(coordinator,batch+"-intent",hash);
            int ordinal=0;
            for(var v:versions){
                store.check(epoch);
                String key=batch+"-"+String.format(Locale.ROOT,"%010d",ordinal++)+"-"+v.key();
                rest.publish(paths.get(v.table()),key,Codec.encode(Map.of(
                        "version",v,"coordinator",coordinator,"seal",seal,"hash",hash)));
            }
            // Reapply the final value per key after any interrupted batch. Only sealed
            // history defines transaction visibility, live rows are a convenience view.
            Map<String,HBaseRowVersions.Version> latest=new LinkedHashMap<>();
            for(var v:versions)latest.put(prefixes.get(v.table())+"-live-"+v.key(),v);
            for(var entry:latest.entrySet()){
                store.check(epoch);
                var v=entry.getValue();
                rest.project(paths.get(v.table()),entry.getKey(),"DELETE".equals(v.operation())?null:Codec.encode(v.row()));
            }
            store.check(epoch);
            rest.publish(coordinator,seal,Codec.encode(Map.of("hash",hash,"count",versions.size(),"tables",paths)));
        }
        store.committed(epoch,sequence,tx.id,hash);
    }
    @Override public Map<String,Object> diagnostics(){return Map.of("id",id(),"consistency",consistency().name());}
    @Override public void close(){prepared.clear();tables.clear();}
}
