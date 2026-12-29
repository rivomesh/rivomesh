import io.github.rivomesh.hbase.replication.SeedFeed;
import org.apache.hadoop.hbase.*;
import org.apache.hadoop.hbase.client.*;

import org.apache.hadoop.hbase.util.Bytes;
import com.fasterxml.jackson.databind.*;
import java.util.*;

class WalProbe {
    static byte[] b(String s){return Bytes.toBytes(s);}
    static void check(boolean ok){if(!ok)throw new AssertionError();}
    public static void main(String[] args)throws Exception{
        TableName source=TableName.valueOf("orders"),feed=TableName.valueOf("rm_cdc_orders");
        try(Connection c=ConnectionFactory.createConnection(HBaseConfiguration.create());Admin admin=c.getAdmin()){
            if(args[0].equals("seed")){
                admin.createTable(TableDescriptorBuilder.newBuilder(source)
                        .setColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(b("f")).setScope(1).setMaxVersions(1).build()).build());
                try(Table table=c.getTable(source)){
                    table.put(new Put(b("old")).addColumn(b("f"),b("x"),b("seed")));
                }
                SeedFeed.main(new String[]{"orders","test","--writes-paused"});
                return;
            }
            try(Table table=c.getTable(source);Table log=c.getTable(feed)){
                table.put(new Put(b("k")).addColumn(b("f"),b("a"),b("one")));
                table.put(new Put(b("k")).addColumn(b("f"),b("b"),b("two")));
                table.delete(new Delete(b("k")).addColumns(b("f"),b("a")));
                table.delete(new Delete(b("k")).addFamily(b("f")));
                table.delete(new Delete(b("old")).addFamily(b("f")));
                ObjectMapper mapper=new ObjectMapper();
                for(int n=1;n<=5;n++){
                    byte[] data=null;
                    for(int i=0;i<90;i++){
                        byte[] head=log.get(new Get(b("head"))).getValue(b("rm"),b("data"));
                        if(mapper.readTree(head).get("sequence").asLong()>=n){
                            data=log.get(new Get(b("test-"+n))).getValue(b("rm"),b("data"));
                            break;
                        }
                        Thread.sleep(1000);
                    }
                    check(data!=null);
                    JsonNode event=mapper.readTree(data);
                    check(event.get("before").size()==new int[]{0,1,2,1,1}[n-1]);
                    check(event.get("after").size()==new int[]{1,2,1,0,0}[n-1]);
                    System.out.println("PASS WAL "+n);
                }
            }
        }
    }
}
