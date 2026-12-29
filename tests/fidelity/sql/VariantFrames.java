package io.github.rivomesh;
import io.github.rivomesh.cdc.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;

public class VariantFrames {
    static byte[] frame(boolean key,String json){
        var bytes=json.getBytes(StandardCharsets.UTF_8);
        var out=ByteBuffer.allocate(bytes.length+(key?16:8));
        if(key)out.putLong(1);
        return out.putLong(bytes.length).put(bytes).array();
    }
    static TableSchema schema(String... types){
        var t=new TableSchema();t.name="orders";t.database="grid";t.id="orders";
        for(String name:types){
            var c=new TableSchema.Column();
            c.name=name;c.type=TableSchema.Type.valueOf(name);c.length=8;c.precision=12;c.scale=2;
            t.columns.add(c);
        }
        return t;
    }
    static void ti()throws Exception{
        var t=schema("UINT64","INT64","BYTES","DATETIME");
        var names=List.of("bigint","bit","varbinary","datetime").iterator();
        for(var c:t.columns)t.properties.put("mysql.type."+c.name,names.next());
        byte[] key=frame(true,"{\"t\":1,\"ts\":1000,\"scm\":\"grid\",\"tbl\":\"orders\"}");
        String row="""
            {"UINT64":{"t":8,"v":18446744073709551615},"INT64":{"t":16,"v":7},
             "BYTES":{"t":15,"f":1,"v":"\\\\xff\\\\x00A"},"DATETIME":{"t":12,"v":"2026-12-29 00:00:00.000009"}}
            """;
        for(String event:List.of("{\"u\":"+row+"}","{\"p\":"+row+",\"u\":"+row+"}","{\"d\":"+row+"}")){
            var change=TiOpenProtocol.decode(t,key,frame(false,event)).getFirst().image();
            var cells=change.after==null?change.before:change.after;
            assert cells.stream().map(c->c.value).toList().equals(List.of("18446744073709551615","7","/wBB","2026-12-29 00:00:00.000009"));
        }
        for(String bad:List.of(row.replace("615","616"),row.replace(":7}",":8}"),row.replace("xff","xfg"),row.replace("000009","0000099"))){
            try{TiOpenProtocol.decode(t,key,frame(false,"{\"u\":"+bad+"}"));throw new AssertionError();}
            catch(IllegalArgumentException expected){}
        }
    }
    static void ob()throws Exception{
        var t=schema("INT64","STRING","DECIMAL");
        var tx=new ArrayList<SourceTransaction>();
        var frames=List.of("EVENT 6 2 11000","EVENT 0 2 11000 grid orders 0 3 31 EMPTY 312e32",
            "EVENT 1 2 11000 grid orders 3 31 EMPTY 312e32 3 31 NULL 302e3031",
            "EVENT 2 2 11000 grid orders 3 31 NULL 302e3031 0","EVENT 7 2 11000");
        OceanBaseCdcReader.read("src",2,"epoch",t,null,0,frames,tx::add);
        var update=tx.getFirst().changes.get(1);
        assert update.before.get(1).value.equals("") && update.after.get(1).value==null;
        assert update.before.get(2).value.equals("1.20");
        try{
            OceanBaseCdcReader.read("src",2,"epoch",t,null,0,frames.stream().map(f->f.replace("3 31 EMPTY","2 31 EMPTY")).toList(),tx::add);
            throw new AssertionError();
        }catch(IllegalArgumentException e){assert e.getMessage().equals("OB_WIDTH");}
        try{
            OceanBaseCdcReader.read("src",2,"epoch",t,null,0,
                    frames.stream().map(f->f.replace("3 31 EMPTY 312e32 3","0 3")).toList(),tx::add);
            throw new AssertionError();
        }catch(IllegalArgumentException e){assert e.getMessage().equals("OB_INCOMPLETE_IMAGE");}
        assert tx.size()==1;
    }
    static void guards(){
        var t=schema("BYTES");
        var c=t.columns.getFirst();
        t.sourceEngine="InnoDB";
        t.primaryKey.add(c.name);
        c.length=4;c.sourceType="binary(4)";
        t.properties.put("mysql.type."+c.name,"binary");
        var profile="mysql-variant-v1";
        var percona=JdbcTargetPairings.find("PERCONA_SERVER","PERCONA_SERVER");
        assert Arrays.equals(percona.binaryParameter(profile,t,c,new byte[]{-1}),new byte[]{-1,0,0,0});
        c.sourceType="binary(3)";
        try{percona.nativeType(profile,t,c);throw new AssertionError();}
        catch(IllegalArgumentException e){assert e.getMessage().equals("VARIANT_COLUMN_UNSUPPORTED");}
        assert JdbcTargetPairings.find("MYSQL","MYSQL").nativeType(profile,t,c)==null;
        for(String name:List.of("MARIADB","TIDB","POLARDB","OCEANBASE","PERCONA_SERVER")){
            var provider=JdbcTargetPairings.find(name,name);
            assert provider.targetProducts().equals(Set.of(name));
            assert provider.nativeTypeProfiles().equals(Set.of(profile));
            assert provider.nativeType("mysql-scalar-v2",t,c)==null;
        }
    }
    public static void main(String[] args)throws Exception{
        guards();ti();ob();System.out.println("PASS TiCDC & OBCDC frame checks");
    }
}
