package io.github.rivomesh.hbase.replication;

import com.fasterxml.jackson.databind.*;
import org.apache.hadoop.hbase.*;
import org.apache.hadoop.hbase.client.*;
import java.util.*;
import static io.github.rivomesh.hbase.replication.OrderedWalEndpoint.require;

/** HBase SDK process. An administrator fixes the two table names and encoded Region IDs in the launcher. */
public final class NativeCellWriter {
    private static void confirm(Table table,byte[] row,List<Cell> edits)throws Exception{
        Result result=table.get(new Get(row).readAllVersions());
        for(Cell edit:edits){
            KeyValue.Type type=KeyValue.Type.codeToType(edit.getTypeByte());
            boolean family=type==KeyValue.Type.DeleteFamily || type==KeyValue.Type.DeleteFamilyVersion;
            boolean range=type==KeyValue.Type.DeleteColumn || type==KeyValue.Type.DeleteFamily;
            boolean found=false;
            for(Cell current:result.rawCells()){
                if(!CellUtil.matchingFamily(current,edit) || !family && !CellUtil.matchingQualifier(current,edit))continue;
                if(range ? current.getTimestamp()<=edit.getTimestamp() : current.getTimestamp()==edit.getTimestamp()){
                    require(type==KeyValue.Type.Put && CellUtil.matchingValue(current,edit));
                    found=true;
                }
            }
            require(found==(type==KeyValue.Type.Put));
        }
    }

    public static void main(String[] args)throws Exception{
        JsonNode request=new ObjectMapper().readTree(System.in);
        require(args.length==4 && args[0].equals(request.path("source").asText())
                && args[1].equals(request.path("target").asText())
                && args[2].equals(request.path("sourceRegion").asText())
                && args[3].equals(request.path("targetRegion").asText()) && request.path("batch").isArray());
        TableName source=TableName.valueOf(args[0]),target=TableName.valueOf(args[1]);
        try(Connection db=ConnectionFactory.createConnection(HBaseConfiguration.create());Admin admin=db.getAdmin();
                Table table=db.getTable(target)){
            NativeCells.check(admin,source,target,args[2]);
            require(admin.getRegions(target).get(0).getEncodedName().equals(args[3]));
            for(JsonNode item:request.get("batch")){
                byte[] row=item.get("key").binaryValue();
                List<Cell> cells=new ArrayList<>();
                for(JsonNode node:item.get("cells")){
                    byte[] col=node.get("column_base64").binaryValue();
                    int split=0;
                    while(split<col.length && col[split]!=':')split++;
                    require(split>0 && split<col.length && node.path("timestamp").isIntegralNumber()
                            && node.get("timestamp").canConvertToLong());
                    byte[] family=Arrays.copyOfRange(col,0,split), q=Arrays.copyOfRange(col,split+1,col.length);
                    KeyValue.Type type=KeyValue.Type.valueOf(node.path("kind").asText("Put"));
                    byte[] value=node.get("value_base64").binaryValue();
                    require(type==KeyValue.Type.Put || value.length==0);
                    cells.add(new KeyValue(row,family,q,node.get("timestamp").longValue(),type,value));
                }
                NativeCells.apply(table,cells);
                confirm(table,row,cells);
            }
        }
        System.out.println("NATIVE_CELLS_OK "+request.get("batch").size());
    }
}
