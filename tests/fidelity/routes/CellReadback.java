package io.github.rivomesh.hbase;

import java.util.Arrays;
import java.nio.file.*;
import io.github.rivomesh.cdc.Codec;

/** Verify the latest visible cell independently of the RegionServer client.
 * CellRoute additionally checks the complete version set via a native Get. */
public class CellReadback {
    public static void main(String[] args) throws Exception {
        var rest=new HBaseRest(args[0],null,null);
        var cursor=rest.scanner(HBaseRest.tablePath("default","copy"));
        try {
            var page=rest.next(cursor,65536);
            long expected=Long.parseLong(args[2]);
            if(expected==0){
                assert page==null : page;
            }else{
                assert page!=null && page.path("Row").size()==1 : page;
                var row=page.get("Row").get(0);
                assert Arrays.equals(row.get("key").binaryValue(),new byte[]{0,-1,0}) : row;
                assert row.path("Cell").size()==1 : row;
                var cell=row.get("Cell").get(0);
                assert Arrays.equals(cell.get("column").binaryValue(),new byte[]{'f',':',-1,0}) : cell;
                assert Arrays.equals(cell.get("$").binaryValue(),new byte[]{1,0,-5}) : cell;
                assert cell.path("timestamp").asLong()==expected : cell;
                assert rest.next(cursor,65536)==null;
            }
            if(args.length>3){
                var file=Path.of(args[3]);
                var image=Codec.JSON.readTree(Codec.encode(page));
                if(Files.exists(file)) assert image.equals(Codec.JSON.readTree(Files.readString(file))) : args[1];
                Files.writeString(file,Codec.encode(page));
            }
            System.out.println("PASS packaged Stargate "+args[1]+" latest="+expected);
        }finally{
            rest.closeScanner(cursor);
        }
    }
}
