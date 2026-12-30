package io.github.rivomesh.hbase;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.NativeSnapshotProvider.SourceSettings;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.*;
import java.nio.charset.StandardCharsets;
import java.util.*;

/** One application-published row change per sequence. The producer advances head last. */
final class HBaseChangeSource implements JournalBoundSource, io.github.rivomesh.api.ReplicationProfile.BoundCapture {
    private final boolean wal;
    private final String region;
    private boolean route(JsonNode doc){
        if(region==null)return walRecord(doc);
        if(!region.equals(doc.path("region").asText()))throw gap();
        return switch(doc.path("protocol").asText("")){
            case "HBASE_CELLS_WAL_V1" -> {
                if(doc.path("sequence").asLong()>0 && (!doc.path("wal").isIntegralNumber() || doc.path("wal").asLong()<=0))throw gap();
                yield true;
            }
            case "HBASE_CELLS_APPEND_V1" -> false;
            default -> throw gap();
        };
    }
    private String generation;

    @Override public void bindGeneration(String value) {
        if (generation != null) throw new IllegalStateException("GENERATION_ALREADY_BOUND");
        generation = Objects.requireNonNull(value);
    }
    @Override public String captureRouteId() { return wal ? "WAL_REPLICATION" : "APPEND_FEED"; }
    @Override public void validateCheckpoint(SourcePosition position) { seq(position); }

    private static boolean walRecord(JsonNode doc) {
        if (doc.has("wal") || doc.has("region")) {
            if (!doc.path("wal").isIntegralNumber() || doc.path("wal").longValue()<0
                    || !doc.path("region").isTextual() || doc.path("region").asText().isBlank()) throw gap();
            return true;
        }
        if (doc.has("protocol")) {
            if (!"HBASE_WAL_V1".equals(doc.path("protocol").asText()) || doc.path("sequence").asLong()!=0)
                throw gap();
            return true;
        }
        return false;
    }

    private final HBaseSnapshotSource source;
    private final TableSchema table;
    private final HBaseRest rest;
    private final String path,cluster,epoch,endpoint;

    HBaseChangeSource(SourceSettings settings,HBaseSnapshotSource source)throws Exception{
        this.source=source;
        table=source.discover().getFirst();
        var login=settings.login();
        rest=new HBaseRest(login.endpoint(),login.username(),login.credential());
        cluster=settings.clusterId();
        region=settings.sameProduct()?HBaseCellDelivery.region(table):null;
        endpoint=Codec.sha256(HBaseRest.endpoint(login.endpoint()).toString()+(region==null?"":"/"+region));
        path="/"+HBaseRest.tablePath(table.database,"rm_cdc_"+table.name)+"/";
        var initial=read("head");
        wal=route(initial);
        epoch=initial.path("epoch").asText("");
        if(!epoch.matches("[A-Za-z0-9_-]{1,64}"))throw gap();
        head();
    }

    private static IllegalStateException gap(){return new IllegalStateException("SOURCE_LOG_GAP");}
    private JsonNode read(String key)throws Exception{
        JsonNode rows;
        try{rows=rest.get(path+key,2*1024*1024).path("Row");}
        catch(HBaseRest.ResponseError error){if(error.status==404)throw gap();throw error;}
        var cells=rows.path(0).path("Cell");
        if(rows.size()!=1 || !Base64.getEncoder().encodeToString(key.getBytes(StandardCharsets.UTF_8))
                .equals(rows.path(0).path("key").asText()) || cells.size()!=1
                || !"cm06ZGF0YQ==".equals(cells.path(0).path("column").asText()))throw gap();
        var doc=Codec.JSON.readTree(Base64.getDecoder().decode(cells.path(0).path("$").asText()));
        if(!doc.isObject() || !doc.path("sequence").isIntegralNumber() || !doc.path("sequence").canConvertToLong()
                || !doc.path("epoch").isTextual() || doc.path("sequence").longValue()<0)throw gap();
        return doc;
    }
    private long head()throws Exception{
        var doc=read("head");
        if(!epoch.equals(doc.path("epoch").asText()))throw gap();
        if (route(doc)!=wal) throw new IllegalStateException("CAPTURE_ROUTE_CHANGED");
        return doc.get("sequence").longValue();
    }
    private SourcePosition at(long n){
        return new SourcePosition(1,type(),cluster,Map.of("epoch",epoch,"sequence",Long.toString(n),
                "table",table.id,"endpoint",endpoint,"mode",wal ? "wal-feed-v1" : "ordered-feed-v1"));
    }
    private long seq(SourcePosition position){
        if (!(wal ? "wal-feed-v1" : "ordered-feed-v1").equals(position.getPayload().get("mode")))
            throw new IllegalStateException("CAPTURE_ROUTE_CHANGED");
        long n=Long.parseLong(position.getPayload().get("sequence"));
        if(n<0 || !at(n).equals(position))throw gap();
        return n;
    }
    private String prefix(){return "hbase/"+table.id+"/"+epoch+"/";}
    @Override public String type(){return source.type();}
    @Override public List<TableSchema> discover(){return List.of(table);}
    @Override public SourcePosition position()throws Exception{return at(head());}
    @Override public boolean covers(SourcePosition a,SourcePosition b){return seq(a)>=seq(b);}
    @Override public boolean includes(SourcePosition position,String id){
        if(id==null || !id.startsWith(prefix()))return false;
        long n=Long.parseLong(id.substring(prefix().length()));
        return n>0 && n<=seq(position);
    }
    @Override public Snapshot snapshot(TableSchema selected)throws Exception{
        if(!Codec.encode(table).equals(Codec.encode(selected)))throw gap();
        var start=position();
        var scan=source.snapshot(selected);
        return new Snapshot(){
            @Override public SourcePosition baseline(){return start;}
            @Override public List<List<Cell>> next(int limit)throws Exception{
                var page=scan.next(limit);
                if(page.isEmpty() && !position().equals(start))throw new IllegalStateException("HBASE_SOURCE_NOT_QUIESCED");
                return page;
            }
            @Override public void close()throws Exception{scan.close();}
        };
    }
    private static List<Cell> image(String key,JsonNode cells){
        if(cells.isNull())return null;
        if(!cells.isArray() || cells.isEmpty())throw gap();
        var seen=new HashSet<String>();
        for(var cell:cells){
            String name=cell.path("column_base64").asText("");
            if(cell.size()!=3 || name.isEmpty() || !seen.add(name) || !cell.path("value_base64").isTextual()
                    || !cell.path("timestamp").isIntegralNumber() || !cell.path("timestamp").canConvertToLong()
                    || cell.get("timestamp").longValue()<0)throw gap();
            Base64.getDecoder().decode(name);
            Base64.getDecoder().decode(cell.get("value_base64").textValue());
        }
        String value=Codec.encode(cells);
        if(value.length()+key.length()>524288)throw gap();
        return List.of(Cell.value(key),Cell.value(value));
    }
    private List<Cell> mutations(String key,JsonNode cells){
        if(!cells.isArray() || cells.isEmpty())throw gap();
        var seen=new HashSet<String>();
        for(var c:cells){
            if(c.size()!=4 || !c.path("column_base64").isTextual() || !c.path("value_base64").isTextual()
                    || !c.path("timestamp").isIntegralNumber() || !c.get("timestamp").canConvertToLong()
                    || c.get("timestamp").longValue()<0 || c.get("timestamp").longValue()==Long.MAX_VALUE
                    || !Set.of("Put","Delete","DeleteColumn","DeleteFamily","DeleteFamilyVersion").contains(c.path("kind").asText())
                    || !seen.add(c.get("column_base64").textValue()+"/"+c.get("timestamp")))throw gap();
            Base64.getDecoder().decode(c.get("column_base64").textValue());
            Base64.getDecoder().decode(c.get("value_base64").textValue());
        }
        var value=Codec.encode(cells);
        if(value.length()+key.length()>524288)throw gap();
        return List.of(Cell.value(key),Cell.value(value));
    }
    private SourceTransaction next(long previous)throws Exception{
        long last=head();
        if(last<previous)throw gap();
        if(last==previous)return null;
        long n=previous+1;
        var doc=read(epoch+"-"+n);
        if(doc.path("sequence").longValue()!=n || !epoch.equals(doc.path("epoch").textValue()))throw gap();
        String key=doc.path("row_key").asText("");
        byte[] bytes=Base64.getDecoder().decode(key);
        if(bytes.length==0 || bytes.length>2048 || !Base64.getEncoder().encodeToString(bytes).equals(key))throw gap();
        var tx=new SourceTransaction();
        tx.id=prefix()+n;
        tx.position=at(n);
        if (route(doc)!=wal) throw new IllegalStateException("CAPTURE_ROUTE_CHANGED");
        tx.streamGeneration=generation==null?epoch:generation;
        var change=new Change();
        change.eventId=tx.id+"/1";
        change.tableId=table.id;
        change.schemaVersion=table.version;
        if(region!=null){
            // Each ordered record inserts an immutable mutation batch. The cell kind carries the delete scope.
            change.after=mutations(key,doc.path("mutations"));
            change.operation=Change.Operation.INSERT;
        }else{
            change.before=image(key,doc.path("before"));
            change.after=image(key,doc.path("after"));
            if(change.before==null && change.after==null)throw gap();
            change.operation=change.before==null?Change.Operation.INSERT:change.after==null?Change.Operation.DELETE:Change.Operation.UPDATE;
        }
        tx.changes.add(change);
        tx.validate();
        return tx;
    }
    @Override public Stream stream(SourcePosition captured,Receiver receiver){
        return new OrderedChangeReader(seq(captured),receiver,this::next);
    }
    @Override public void validateFailover(SourcePosition captured,List<SourcePosition> required)throws Exception{
        checkTopology(captured,required);
        if(captured!=null)next(seq(captured));
    }
    @Override public void checkTopology(SourcePosition captured,List<SourcePosition> required)throws Exception{
        source.checkTopology(null,List.of());
        if(region!=null && !region.equals(HBaseCellDelivery.region(rest,HBaseRest.tablePath(table.database,table.name))))throw gap();
        long n=head();
        if(captured!=null && seq(captured)>n || required.stream().anyMatch(p->seq(p)>n))throw gap();
    }
    @Override public void requireSeparateDatabase(String driver,String url,String user,String password){}
    @Override public void close(){source.close();}
}
