package io.github.rivomesh;

import io.github.rivomesh.cdc.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import static io.github.rivomesh.PgSlotProtocol.require;

/** Restricted decoderbufs reader for int4, varchar and textual numeric. Unknown wire types fail closed. */
final class KingbaseDecoderbufs implements PgSlotProtocol {
    @Override public boolean supportsOid(String oid){
        return PgSlotProtocol.super.supportsOid(oid)||"1700".equals(oid);
    }
    public String route(){return "KINGBASE_DECODERBUFS_V1";}
    public String plugin(){return "decoderbufs";}
    public String headFunction(){return "pg_current_wal_insert_lsn";}
    public String confirmedColumn(){return "confirmed_flush_lsn";}
    public boolean binary(){return true;}

    private static long integer(ByteBuffer b){
        long result=0;
        for(int shift=0;shift<=63;shift+=7){
            int v=b.get()&255;
            require(shift<63 || v<=1);
            result|=(long)(v&127)<<shift;
            if(v<128)return result;
        }
        throw new IllegalArgumentException("KINGBASE_VARINT");
    }
    private static final class Fields {
        final Map<Integer,List<Object>> values=new HashMap<>();
        Fields(byte[] bytes){
            var b=ByteBuffer.wrap(bytes);
            int count=0;
            while(b.hasRemaining()){
                long tag=integer(b);
                require(tag>=8 && tag<1024 && ++count<1024);
                Object v;
                if((tag&7)==0)v=integer(b);
                else{
                    require((tag&7)==2);
                    int n=Math.toIntExact(integer(b));
                    require(n>=0 && n<=b.remaining());
                    byte[] data=new byte[n];
                    b.get(data);
                    v=data;
                }
                values.computeIfAbsent((int)(tag>>>3),k->new ArrayList<>()).add(v);
            }
        }
        Object one(int id){
            var field=values.get(id);
            require(field!=null && field.size()==1);
            return field.getFirst();
        }
        long number(int id){return (long)one(id);}
        String text(int id)throws Exception{
            return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap((byte[])one(id))).toString();
        }
    }

    private List<Cell> image(TableSchema table,List<Object> columns)throws Exception{
        if(columns==null)return null;
        require(columns.size()==table.columns.size());
        var result=new ArrayList<Cell>();
        for(var raw:columns){
            var f=new Fields((byte[])raw);
            var column=table.columns.get(result.size());
            String oid=table.properties.get("pg.oid."+column.name);
            require(supportsOid(oid) && column.name.equals(f.text(1)) && Long.parseLong(oid)==f.number(2));
            int value=oid.equals("23")?4:9;
            require(Set.of(1,2,3,value).containsAll(f.values.keySet()));
            String text=null;
            if(f.values.containsKey(value))text=value==4?Integer.toString(Math.toIntExact(f.number(4))):f.text(9);
            require(text!=null || column.nullable);
            if(oid.equals("1700") && text!=null){
                require(text.matches("-?[0-9]+([.][0-9]+)?"));
                var number=new java.math.BigDecimal(text);
                require(number.scale()==column.scale && number.precision()<=column.precision);
            }
            result.add(PgTextValues.value(column,text));
        }
        return result;
    }
    public List<Change> decode(TableSchema table,List<Frame> frames)throws Exception{
        var changes=new ArrayList<Change>();
        for(var frame:frames){
            var f=new Fields(HexFormat.of().parseHex(frame.data()));
            require(f.number(1)==Long.parseLong(frame.xid()));
            if(frame==frames.getLast()){
                require(f.number(9)==1 && !f.values.containsKey(5));
                break;
            }
            require(table.database.equals(f.text(3)) && table.name.equals(f.text(4)));
            var op=switch(Math.toIntExact(f.number(5))){
                case 0 -> Change.Operation.INSERT;
                case 1 -> Change.Operation.UPDATE;
                case 2 -> Change.Operation.DELETE;
                default -> throw new IllegalArgumentException("KINGBASE_OPERATION");
            };
            changes.add(PgSlotProtocol.change(table,op,image(table,f.values.get(7)),image(table,f.values.get(6))));
        }
        return changes;
    }
}
