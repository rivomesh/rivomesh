import io.github.rivomesh.hbase.replication.*;
import java.util.*;
import org.apache.hadoop.hbase.*;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.replication.ReplicationPeerConfig;
import org.apache.hadoop.hbase.util.Bytes;

class CellRoute {
    static byte[] f=Bytes.toBytes("f"),r={0,-1,0},q={-1,0},v={1,0,-5};
    static void check(boolean ok){if(!ok)throw new AssertionError();}
    static void await(Table table,int size,long ts)throws Exception{
        for(int retry=0;retry<75;retry++){
            Result result=table.get(new Get(r).readAllVersions());
            if(result.size()==size&&(size==0||result.rawCells()[0].getTimestamp()==ts)){
                for(int i=0;i<size;i++){
                    Cell cell=result.rawCells()[i];
                    check(cell.getTimestamp()==ts-i);
                    check(CellUtil.matchingRow(cell,r) && CellUtil.matchingColumn(cell,f,q));
                    check(CellUtil.matchingValue(cell,v));
                }
                return;
            }
            Thread.sleep(1000);
        }
        throw new AssertionError("missing "+size+" at "+ts);
    }
    static boolean interactive;
    static void inspect(String stage,int version)throws Exception{
        if(!interactive)return;
        System.out.println("CHECK "+stage+" "+version);
        System.out.flush();
        if(System.in.read()!='Y')throw new AssertionError("readback failed");
    }
    public static void main(String[] args)throws Exception{
        interactive=args.length==1 && args[0].equals("readback");
        TableName from=TableName.valueOf("original"),to=TableName.valueOf("copy");
        try(Connection db=ConnectionFactory.createConnection(HBaseConfiguration.create()); Admin admin=db.getAdmin()){
            for(TableName n:new TableName[]{from,to})
                admin.createTable(TableDescriptorBuilder.newBuilder(n).setColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(f)
                    .setMaxVersions(5).setScope(n.equals(from)?1:0).build()).build());
            String region=admin.getRegions(from).get(0).getEncodedName();
            NativeCells.check(admin,from,to,region);
            try{NativeCells.check(admin,from,to,region+"other");throw new AssertionError();}catch(java.io.IOException expected){}
            try(Table data=db.getTable(from);Table dest=db.getTable(to)){
                data.put(new Put(r).addColumn(f,q,101,v).addColumn(f,q,102,v));
                for(int i=0;i<2;i++)NativeCells.snapshot(data,dest);
                await(dest,2,102);
                inspect("snapshot",102);
                try{NativeCells.apply(dest,Collections.<Cell>singletonList(new KeyValue(r,f,q,102,new byte[]{3})));throw new AssertionError();}
                catch(java.io.IOException expected){}
                for(int i=0;i<2;i++)NativeCells.apply(dest,Collections.<Cell>singletonList(new KeyValue(r,f,q,101,KeyValue.Type.Delete)));
                await(dest,1,102);
                // Replay a complete append record twice and reject a conflicting batch before any put.
                for(int i=0;i<2;i++)NativeCells.apply(dest,Collections.<Cell>singletonList(new KeyValue(r,f,q,101,v)));
                await(dest,1,102);
                try{
                    NativeCells.apply(dest,Arrays.<Cell>asList(new KeyValue(r,f,q,103,v),new KeyValue(r,f,q,103,new byte[]{4})));
                    throw new AssertionError("conflicting cell");
                }catch(java.io.IOException expected){}
                await(dest,1,102);
                System.out.println("PASS HBase snapshot/append exact delete");
                inspect("append",102);
                admin.flush(from);
                try(RegionLocator loc=db.getRegionLocator(from)){admin.rollWALWriter(loc.getRegionLocation(r).getServerName());}
                admin.addReplicationPeer("native_cells",ReplicationPeerConfig.newBuilder().setSerial(true)
                    .setReplicationEndpointImpl(OrderedWalEndpoint.class.getName())
                    .setReplicateAllUserTables(false).setTableCFsMap(Collections.singletonMap(from,Collections.<String>emptyList()))
                    .putConfiguration("rivomesh.epoch","e1").putConfiguration("rivomesh.sourceRegion",region)
                    .putConfiguration("rivomesh.nativeTarget","copy").build());
                data.put(new Put(r).addColumn(f,q,103,v));await(dest,2,103);
                inspect("wal-put",103);
                try{
                    NativeCells.check(admin,from,to,region+"other");
                    throw new AssertionError("region drift accepted");
                }catch(java.io.IOException expected){}
                await(dest,2,103);
                System.out.println("PASS WAL Region drift rejected, versions 103 and 102 intact");
                inspect("wal-drift",103);
                data.delete(new Delete(r).addColumns(f,q,102));await(dest,1,103);
                inspect("wal-range",103);
                data.delete(new Delete(r).addFamily(f,104));await(dest,0,0);
                inspect("wal-family",0);
                System.out.println("PASS HBase WAL version/range/family");
            }
        }
    }
}
