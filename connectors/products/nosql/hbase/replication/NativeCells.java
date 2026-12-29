package io.github.rivomesh.hbase.replication;

import org.apache.hadoop.hbase.*;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.util.Bytes;
import java.io.IOException;
import java.util.*;
import static io.github.rivomesh.hbase.replication.OrderedWalEndpoint.require;

/** Single-region, single writer, explicit timestamps. The caller owns the durable feed cursor. */
public final class NativeCells {
    private NativeCells(){}
    public static void check(Admin admin, TableName source,TableName target,String region)throws IOException{
        List<RegionInfo> regions=admin.getRegions(source);
        require(!source.equals(target)&&regions.size()==1&&regions.get(0).getEncodedName().equals(region)
            &&admin.getRegions(target).size()==1);
        TableDescriptor a=admin.getDescriptor(source),b=admin.getDescriptor(target);
        require(a.getColumnFamilyCount()==b.getColumnFamilyCount());
        for(ColumnFamilyDescriptor f:a.getColumnFamilies()){
            ColumnFamilyDescriptor g=b.getColumnFamily(f.getName());
            require(f.getScope()==1&&g!=null&&g.getScope()==0&&f.getMaxVersions()==g.getMaxVersions()
                &&f.getTimeToLive()==Integer.MAX_VALUE&&g.getTimeToLive()==Integer.MAX_VALUE);
        }
    }
    public static void snapshot(Table from,Table to)throws IOException {
        require(!from.getName().equals(to.getName()));
        try(ResultScanner scan=from.getScanner(new Scan().readAllVersions().setCacheBlocks(false))){
            for(Result r:scan){require(!r.mayHaveMoreCellsInRow());apply(to,r.listCells());}
        }
    }
    public static void apply(Table to,List<Cell> cells)throws IOException{
        require(!cells.isEmpty());
        byte[] row=CellUtil.cloneRow(cells.get(0));
        RowMutations changes=new RowMutations(row);
        Map<Cell,Cell> seen=new TreeMap<>((a,b)->CellComparator.getInstance().compare(a,b,true));
        Result existing=to.get(new Get(row).readAllVersions());
        for(Cell cell:cells){
            byte[] family=CellUtil.cloneFamily(cell),q=CellUtil.cloneQualifier(cell);
            long ts=cell.getTimestamp();
            require(ts>=0&&ts<Long.MAX_VALUE&&CellUtil.matchingRows(cell,row)&&cell.getTagsLength()==0);
            Delete d=new Delete(row);
            switch(KeyValue.Type.codeToType(cell.getTypeByte())){
                case Put:
                    for(Cell old:existing.getColumnCells(family,q))
                        require(old.getTimestamp()!=ts||CellUtil.matchingValue(old,cell));
                    Cell prior=seen.put(cell,cell);
                    require(prior==null||CellUtil.matchingValue(prior,cell));
                    changes.add(new Put(row).addColumn(family,q,ts,CellUtil.cloneValue(cell)));
                    continue;
                case Delete: d.addColumn(family,q,ts); break;
                case DeleteColumn: d.addColumns(family,q,ts); break;
                case DeleteFamily: require(q.length==0); d.addFamily(family,ts); break;
                case DeleteFamilyVersion: require(q.length==0); d.addFamilyVersion(family,ts); break;
                default: throw new IOException("HBASE_UNKNOWN_CELL");
            }
            changes.add(d);
        }
        to.mutateRow(changes);
    }
}
