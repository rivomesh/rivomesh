package io.github.rivomesh.hbase.replication;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.*;
import org.apache.hadoop.hbase.*;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.replication.BaseReplicationEndpoint;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.wal.WAL;
import java.io.IOException;
import java.util.*;

/** RegionServer-side bridge. Deploy separately, only for a seeded single-region table. */
public final class OrderedWalEndpoint extends BaseReplicationEndpoint {
    private static final ObjectMapper JSON=new ObjectMapper();
    private static final byte[] RM=Bytes.toBytes("rm"), DATA=Bytes.toBytes("data");
    private Connection connection;
    private TableName source,feed;
    private String epoch,region;
    private TableName nativeTarget;
    private boolean versioned;

    @Override public UUID getPeerUUID(){return ctx.getClusterId();}
    @Override public boolean canReplicateToSameCluster(){return true;}

    @Override public void start(){startAsync();}
    @Override public void stop(){stopAsync();}
    @Override protected void doStart(){
        try{
            Map<TableName,List<String>> selected=ctx.getPeerConfig().getTableCFsMap();
            require(selected!=null && selected.size()==1 && ctx.getPeerConfig().isSerial());
            source=selected.keySet().iterator().next();
            require(selected.get(source)==null || selected.get(source).isEmpty());
            require(!source.getQualifierAsString().startsWith("rm_cdc_"));
            feed=TableName.valueOf(source.getNamespaceAsString(),"rm_cdc_"+source.getQualifierAsString());
            epoch=ctx.getPeerConfig().getConfiguration().get("rivomesh.epoch");
            require(epoch!=null && epoch.matches("[A-Za-z0-9_]{1,64}"));
            connection=ConnectionFactory.createConnection(ctx.getConfiguration());
            String target=ctx.getPeerConfig().getConfiguration().get("rivomesh.nativeTarget");
            versioned="HBASE_CELLS_WAL_V1".equals(ctx.getPeerConfig().getConfiguration().get("rivomesh.feedProtocol"));
            if(versioned){
                require(target==null);
                region=ctx.getPeerConfig().getConfiguration().get("rivomesh.sourceRegion");
                require(region!=null);
            }
            if(target!=null){
                nativeTarget=TableName.valueOf(target);
                region=ctx.getPeerConfig().getConfiguration().get("rivomesh.sourceRegion");
                try(Admin admin=connection.getAdmin()){NativeCells.check(admin,source,nativeTarget,region);}
                notifyStarted();
                return;
            }
            try(Admin admin=connection.getAdmin()){
                require(admin.getRegions(source).size()==1);
                if(versioned)require(region.equals(admin.getRegions(source).get(0).getEncodedName()));
                for(ColumnFamilyDescriptor family:admin.getDescriptor(source).getColumnFamilies())
                    require(family.getScope()==1 && (versioned || family.getMaxVersions()==1) && family.getTimeToLive()==Integer.MAX_VALUE);
                ColumnFamilyDescriptor family=admin.getDescriptor(feed).getColumnFamily(RM);
                require(family!=null && family.getScope()==0 && family.getTimeToLive()==Integer.MAX_VALUE);
            }
            try(Table table=connection.getTable(feed)){
                byte[] value=read(table,"head");
                require(value!=null && epoch.equals(JSON.readTree(value).path("epoch").asText()));
            }
            notifyStarted();
        }catch(Exception error){
            if(connection!=null)try{connection.close();}catch(IOException ignored){}
            notifyFailed(error);
        }
    }
    @Override protected void doStop(){
        try{if(connection!=null)connection.close();notifyStopped();}
        catch(IOException error){notifyFailed(error);}
    }
    static void require(boolean valid)throws IOException{
        if(!valid)throw new IOException("HBASE_WAL_SCOPE_OR_IMAGE_INVALID");
    }
    private static byte[] read(Table table,String key)throws IOException{
        return table.get(new Get(Bytes.toBytes(key)).addColumn(RM,DATA)).getValue(RM,DATA);
    }
    static void write(Table table,String key,byte[] old,JsonNode data)throws IOException{
        byte[] row=Bytes.toBytes(key);
        Put put=new Put(row).addColumn(RM,DATA,JSON.writeValueAsBytes(data));
        put.setDurability(Durability.SYNC_WAL);
        require(table.checkAndPut(row,RM,DATA,old,put));
    }
    private static String encode(byte[] value){return Base64.getEncoder().encodeToString(value);}

    @Override public synchronized boolean replicate(ReplicateContext batch){
        if(nativeTarget!=null){
            try(Admin admin=connection.getAdmin();Table table=connection.getTable(nativeTarget)){
                NativeCells.check(admin,source,nativeTarget,region);
                for(WAL.Entry e:batch.getEntries()){
                    require(source.equals(e.getKey().getTableName())&&region.equals(Bytes.toString(e.getKey().getEncodedRegionName())));
                    NativeCells.apply(table,e.getEdit().getCells());
                }
                return true;
            }catch(Exception failure){return false;}
        }
        try(Table table=connection.getTable(feed)){
            for(WAL.Entry entry:batch.getEntries()){
                require(source.equals(entry.getKey().getTableName()));
                if(versioned){
                    require(region.equals(Bytes.toString(entry.getKey().getEncodedRegionName())));
                    publishCells(table,epoch,region,entry.getKey().getSequenceId(),entry.getEdit().getCells());
                }else append(table,epoch,entry);
            }
            return true;
        }catch(Exception error){
            java.util.logging.Logger.getLogger(getClass().getName()).warning("HBase WAL batch unconfirmed: "+error.getClass().getSimpleName());
            return false;
        }
    }

    /** One row mutation per immutable slot. A retry must reproduce the same slot before advancing head. */
    public static void publishCells(Table feed,String epoch,String region,long wal,List<Cell> cells)throws IOException{
        String protocol=wal>0?"HBASE_CELLS_WAL_V1":"HBASE_CELLS_APPEND_V1";
        byte[] raw=read(feed,"head");
        require(raw!=null && !cells.isEmpty() && wal>=0);
        JsonNode head=JSON.readTree(raw);
        require(epoch.equals(head.path("epoch").asText()) && region.equals(head.path("region").asText())
                && protocol.equals(head.path("protocol").asText()) && head.path("sequence").isIntegralNumber());
        if(wal>0 && wal<=head.path("wal").asLong(0))return;
        long seq=Math.addExact(head.get("sequence").longValue(),1L);
        require(seq>0);
        ObjectNode next=JSON.createObjectNode().put("epoch",epoch).put("region",region)
                .put("sequence",seq).put("protocol",protocol);
        if(wal>0)next.put("wal",wal);
        byte[] row=CellUtil.cloneRow(cells.get(0));
        ObjectNode event=next.deepCopy();
        event.put("row_key",encode(row));
        ArrayNode mutations=event.putArray("mutations");
        for(Cell cell:cells){
            require(CellUtil.matchingRows(cell,row) && cell.getTagsLength()==0);
            byte[] column=Bytes.add(CellUtil.cloneFamily(cell),new byte[]{':'},CellUtil.cloneQualifier(cell));
            mutations.addObject().put("column_base64",encode(column)).put("value_base64",encode(CellUtil.cloneValue(cell)))
                    .put("kind",KeyValue.Type.codeToType(cell.getTypeByte()).name()).put("timestamp",cell.getTimestamp());
        }
        require(JSON.writeValueAsBytes(event).length<=524288);
        String key=epoch+"-"+seq;
        byte[] pending=read(feed,key);
        if(pending==null)write(feed,key,null,event);
        else require(Arrays.equals(pending,JSON.writeValueAsBytes(event)));
        write(feed,"head",raw,next);
    }

    static String shadow(String epoch,byte[] row)throws IOException{
        require(row.length>0 && row.length<=2048);
        return "state-"+epoch+"-"+Base64.getUrlEncoder().withoutPadding().encodeToString(row);
    }

    static void append(Table table,String epoch,WAL.Entry entry)throws IOException{
        String region=encode(entry.getKey().getEncodedRegionName());
        long wal=entry.getKey().getSequenceId();
        byte[] original=read(table,"head");
        require(original!=null && wal>0);
        JsonNode head=JSON.readTree(original);
        require(epoch.equals(head.path("epoch").asText()) && head.path("sequence").isIntegralNumber());
        long previous=head.path("sequence").asLong(-1);
        require(previous>=0 && (previous==0 || (region.equals(head.path("region").asText()) && head.path("wal").isIntegralNumber())));
        if(head.has("wal")){
            require(region.equals(head.path("region").asText()) && head.path("wal").isIntegralNumber());
            if(wal<=head.get("wal").longValue())return;
        }
        long seq=Math.addExact(previous,1);
        List<Cell> cells=entry.getEdit().getCells();
        require(!cells.isEmpty());
        byte[] row=CellUtil.cloneRow(cells.get(0));
        String shadow=shadow(epoch,row);
        byte[] current=read(table,shadow);
        String slot=epoch+"-"+seq;
        byte[] pending=read(table,slot);
        JsonNode event;
        if(pending==null){
            JsonNode state=current==null?null:JSON.readTree(current);
            if(state!=null)require(state.path("sequence").asLong(Long.MAX_VALUE)<=previous);
            JsonNode before=state==null?NullNode.instance:state.get("after");
            require(before!=null);
            ArrayNode after=apply(before,cells,row);
            ObjectNode record=JSON.createObjectNode().put("epoch",epoch).put("sequence",seq)
                    .put("region",region).put("wal",wal).put("row_key",encode(row));
            record.set("before",before);
            record.set("after",after.size()==0?NullNode.instance:after);
            if(before.isNull() && after.size()==0){
                write(table,"head",original,JSON.createObjectNode().put("epoch",epoch).put("sequence",previous)
                        .put("region",region).put("wal",wal));
                return;
            }
            require(JSON.writeValueAsBytes(after).length+encode(row).length()<=524288);
            require(JSON.writeValueAsBytes(record).length<=1048576);
            write(table,slot,null,record);
            event=record;
        }else{
            event=JSON.readTree(pending);
            require(event.path("wal").asLong()==wal && region.equals(event.path("region").asText())
                    && encode(row).equals(event.path("row_key").asText()) && epoch.equals(event.path("epoch").asText())
                    && event.path("sequence").asLong()==seq);
        }
        ObjectNode next=JSON.createObjectNode().put("sequence",seq);
        next.set("after",event.get("after"));
        if(current==null || !next.equals(JSON.readTree(current)))write(table,shadow,current,next);
        write(table,"head",original,JSON.createObjectNode().put("epoch",epoch).put("sequence",seq)
                .put("region",region).put("wal",wal));
    }

    static ArrayNode apply(JsonNode before,List<Cell> cells,byte[] row)throws IOException{
        NavigableMap<byte[],JsonNode> columns=new TreeMap<>(Bytes.BYTES_COMPARATOR);
        for(JsonNode field:before)columns.put(Base64.getDecoder().decode(field.get("column_base64").asText()),field);
        for(Cell cell:cells){
            require(CellUtil.matchingRows(cell,row) && cell.getTagsLength()==0);
            byte[] family=Bytes.add(CellUtil.cloneFamily(cell),new byte[]{':'});
            byte[] column=Bytes.add(family,CellUtil.cloneQualifier(cell));
            JsonNode old=columns.get(column);
            long ts=cell.getTimestamp();
            switch(KeyValue.Type.codeToType(cell.getTypeByte())){
                case Put:
                    require(old==null || old.get("timestamp").longValue()<=ts);
                    columns.put(column,JSON.createObjectNode().put("column_base64",encode(column))
                            .put("value_base64",encode(CellUtil.cloneValue(cell))).put("timestamp",ts));
                    break;
                case DeleteColumn:
                    if(old!=null && old.get("timestamp").longValue()<=ts)columns.remove(column);
                    break;
                case DeleteFamily:
                    columns.entrySet().removeIf(e->Bytes.startsWith(e.getKey(),family) && e.getValue().get("timestamp").longValue()<=ts);
                    break;
                default: throw new IOException("HBASE_WAL_VERSION_OR_BULK_EDIT_UNSUPPORTED");
            }
        }
        ArrayNode result=JSON.createArrayNode();
        for(JsonNode field:columns.values())result.add(field);
        return result;
    }
}
