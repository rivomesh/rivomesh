import io.github.rivomesh.hbase.replication.*;
import java.util.*;
import org.apache.hadoop.hbase.*;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.replication.ReplicationPeerConfig;
import org.apache.hadoop.hbase.util.Bytes;
import java.nio.charset.StandardCharsets;

final class CellWorker {
    static final byte[] f=CellRoute.f,r=CellRoute.r,q=CellRoute.q,v=CellRoute.v,rm=Bytes.toBytes("rm");
    static void step(String stage)throws Exception{
        System.out.println("STAGE "+stage);
        System.out.flush();
        if(System.in.read()!='Y')throw new AssertionError("worker failed");
    }
    public static void main(String[] args)throws Exception{
        try(Connection db=ConnectionFactory.createConnection(HBaseConfiguration.create());Admin admin=db.getAdmin()){
            admin.createNamespace(NamespaceDescriptor.create("mirror").build());
            for(boolean wal:new boolean[]{false,true}){
                String name=wal?"walcells":"appendcells";
                TableName from=TableName.valueOf(name),to=TableName.valueOf("mirror:"+name);
                TableName log=TableName.valueOf("rm_cdc_"+name);
                for(TableName t:new TableName[]{from,to})
                    admin.createTable(TableDescriptorBuilder.newBuilder(t).setColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(f)
                        .setMaxVersions(5).setScope(t.equals(from)?1:0).build()).build());
                admin.createTable(TableDescriptorBuilder.newBuilder(log).setColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(rm).build()).build());
                String region=admin.getRegions(from).get(0).getEncodedName();
                NativeCells.check(admin,from,to,region);
                try{NativeCells.check(admin,from,to,region+"other");throw new AssertionError();}catch(java.io.IOException expected){}
                try(Table data=db.getTable(from);Table dest=db.getTable(to);Table feed=db.getTable(log)){
                    data.put(new Put(r).addColumn(f,q,101,v).addColumn(f,q,102,v));
                    String protocol=wal?"HBASE_CELLS_WAL_V1":"HBASE_CELLS_APPEND_V1";
                    String head="{\"sequence\":0,\"epoch\":\"e1\",\"region\":\""+region+"\",\"protocol\":\""+protocol+"\"}";
                    feed.put(new Put(Bytes.toBytes("head")).addColumn(rm,Bytes.toBytes("data"),head.getBytes(StandardCharsets.UTF_8)));
                    if(wal){
                        admin.flush(from);
                        try(RegionLocator loc=db.getRegionLocator(from)){admin.rollWALWriter(loc.getRegionLocation(r).getServerName());}
                        admin.addReplicationPeer("worker_cells",ReplicationPeerConfig.newBuilder().setSerial(true)
                            .setReplicationEndpointImpl(OrderedWalEndpoint.class.getName())
                            .setReplicateAllUserTables(false).setTableCFsMap(Collections.singletonMap(from,Collections.<String>emptyList()))
                            .putConfiguration("rivomesh.epoch","e1").putConfiguration("rivomesh.sourceRegion",region)
                            .putConfiguration("rivomesh.feedProtocol",protocol).build());
                    }
                    String target=admin.getRegions(to).get(0).getEncodedName();
                    step(name+" "+region+" "+target);
                    CellRoute.await(dest,2,102);
                    System.out.println("PASS "+name+" 00ff00 f:ff00 versions 102 and 101");
                    try{NativeCells.apply(dest,Collections.<Cell>singletonList(new KeyValue(r,f,q,102,new byte[]{3})));throw new AssertionError();}
                    catch(java.io.IOException expected){}
                    System.out.println("PASS "+name+" wrong Region and conflicting timestamp rejected");
                    if(!wal){
                        data.delete(new Delete(r).addColumn(f,q,101));
                        OrderedWalEndpoint.publishCells(feed,"e1",region,0,Collections.<Cell>singletonList(new KeyValue(r,f,q,101,KeyValue.Type.Delete)));
                        CellRoute.await(dest,1,102);
                        System.out.println("PASS append exact delete 101 preserved 102");
                    }else{
                        data.put(new Put(r).addColumn(f,q,103,v));
                        CellRoute.await(dest,3,103);
                        data.delete(new Delete(r).addColumns(f,q,102));
                        CellRoute.await(dest,1,103);
                        System.out.println("PASS WAL put 103 and range delete through 102");
                        data.delete(new Delete(r).addFamily(f,104));
                        CellRoute.await(dest,0,0);
                        System.out.println("PASS WAL family delete");
                    }
                    step("verified");
                }
            }
        }
    }
}
