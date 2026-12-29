package io.github.rivomesh.hbase.replication;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.NullNode;
import org.apache.hadoop.hbase.*;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.replication.ReplicationPeerConfig;
import java.util.*;
import static io.github.rivomesh.hbase.replication.OrderedWalEndpoint.*;

/** Offline initialization. Never reuses an existing feed or modifies source rows. */
public final class SeedFeed {
    public static void main(String[] args)throws Exception{
        if(args.length!=3 || !"--writes-paused".equals(args[2]) || !args[1].matches("[A-Za-z0-9_]{1,64}"))
            throw new IllegalArgumentException("SeedFeed namespace:table epoch --writes-paused");
        TableName source=TableName.valueOf(args[0]);
        String name=source.getQualifierAsString(),epoch=args[1];
        require(name.matches("[a-zA-Z][a-zA-Z0-9_]{0,55}") && !name.startsWith("rm_cdc_"));
        TableName feed=TableName.valueOf(source.getNamespaceAsString(),"rm_cdc_"+name);
        String peer="rivomesh_"+epoch;
        ObjectMapper json=new ObjectMapper();
        try(Connection c=ConnectionFactory.createConnection(HBaseConfiguration.create());Admin admin=c.getAdmin()){
            require(!admin.tableExists(feed) && admin.listReplicationPeers().stream().noneMatch(p->peer.equals(p.getPeerId())));
            List<RegionInfo> regions=admin.getRegions(source);
            require(regions.size()==1);
            for(ColumnFamilyDescriptor family:admin.getDescriptor(source).getColumnFamilies())
                require(family.getScope()==1 && family.getMaxVersions()==1 && family.getTimeToLive()==Integer.MAX_VALUE);
            // Start peer replication in a new WAL. Earlier edits are already in the seed.
            admin.flush(source);
            try(RegionLocator locator=c.getRegionLocator(source)){
                admin.rollWALWriter(locator.getRegionLocation(new byte[0]).getServerName());
            }
            admin.createTable(TableDescriptorBuilder.newBuilder(feed)
                    .setColumnFamily(ColumnFamilyDescriptorBuilder.of("rm")).build());
            try(Table data=c.getTable(source);Table log=c.getTable(feed);
                ResultScanner scan=data.getScanner(new Scan().setCacheBlocks(false).setCaching(50))){
                for(Result row:scan){
                    require(!row.mayHaveMoreCellsInRow());
                    seed(json,log,epoch,row);
                }
                require(regions.equals(admin.getRegions(source)));
                write(log,"head",null,json.createObjectNode().put("epoch",epoch).put("protocol","HBASE_WAL_V1").put("sequence",0));
            }
            admin.addReplicationPeer(peer,ReplicationPeerConfig.newBuilder().setSerial(true)
                    .setReplicationEndpointImpl(OrderedWalEndpoint.class.getName())
                    .setReplicateAllUserTables(false).setTableCFsMap(Collections.singletonMap(source,Collections.emptyList()))
                    .putConfiguration("rivomesh.epoch",epoch).build());
        }
    }

    private static void seed(ObjectMapper json,Table log,String epoch,Result row)throws Exception{
        com.fasterxml.jackson.databind.node.ArrayNode image=apply(NullNode.instance,row.listCells(),row.getRow());
        require(json.writeValueAsBytes(image).length+Base64.getEncoder().encodeToString(row.getRow()).length()<=524288);
        write(log,shadow(epoch,row.getRow()),null,json.createObjectNode().put("sequence",0).set("after",image));
    }
}
