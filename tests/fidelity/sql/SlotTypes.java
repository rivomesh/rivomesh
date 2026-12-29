package io.github.rivomesh;

import io.github.rivomesh.cdc.*;
import java.io.ByteArrayOutputStream;
import java.util.*;
import static io.github.rivomesh.PgSlotProtocol.Frame;

public class SlotTypes {
    private static TableSchema table(int type) {
        var t=new TableSchema();
        t.database="public"; t.name="invoice";t.id="one";
        for(int oid:new int[]{23,1043,type}){
            var c=new TableSchema.Column();
            c.sourceType=Integer.toString(oid);
            c.name=switch(oid){case 23->"id";case 1043->"note";default->"v";};
            PostgresFamilySql.configureType(c,oid,oid==1700?4+(12<<16)+2:12);
            t.columns.add(c);t.properties.put("pg.oid."+c.name,c.sourceType);
        }
        return t;
    }
    static class Proto extends ByteArrayOutputStream {
        void num(int n){while(n>127){write(128|(n&127));n>>>=7;}write(n);}
        void field(int id,int n){num(id<<3);num(n);}
        void text(int id,String s){bytes(id,s.getBytes(java.nio.charset.StandardCharsets.UTF_8));}
        void bytes(int id,byte[] b){num((id<<3)+2);num(b.length);writeBytes(b);}
        Frame frame(){return new Frame(2,"42",HexFormat.of().formatHex(toByteArray()));}
        void image(int id,String amount){
            for(var c:table(1700).columns){
                if(c.sourceType.equals("1700")&&amount==null)continue;
                var f=new Proto(); f.text(1,c.name);f.field(2,Integer.parseInt(c.sourceType));
                if(c.name.equals("id"))f.field(4,1);
                else f.text(9,c.name.equals("note")?"中文":amount);
                bytes(id,f.toByteArray());
            }
        }
    }
    static Change king(String amount)throws Exception{
        var row=new Proto();row.field(1,42);row.text(3,"public");row.text(4,"invoice");row.field(5,1);
        row.image(7,"1.20");row.image(6,amount);
        var end=new Proto();end.field(1,42);end.field(9,1);
        return new KingbaseDecoderbufs().decode(table(1700),List.of(row.frame(),end.frame())).getFirst();
    }
    static Change gbase(String type,String bytes)throws Exception{
        Map<String,Object> m=new HashMap<>();
        m.put("op_type","UPDATE");m.put("table_name","public.invoice");
        for(String prefix:List.of("old_keys","columns")){
            m.put(prefix+"_name",List.of("id","note","v"));
            m.put(prefix+"_type",List.of("integer","character varying",type));
            m.put(prefix+"_val",List.of("1","'it''s'","'\\x"+(prefix.equals("columns")?bytes:"00")+"'"));
        }
        return new Gbase8cMppDb().decode(table(17),List.of(new Frame(1,"42","BEGIN 42"),
            new Frame(2,"42",Codec.encode(m)),new Frame(3,"42","COMMIT 42 (at now) CSN 2"))).getFirst();
    }
    public static void main(String[] args)throws Exception{
        var k=king("-9999999999.99");
        assert k.before.get(2).value.equals("1.20")&&k.after.get(2).value.equals("-9999999999.99");
        var g=gbase("bytea","ff00");
        assert g.before.get(2).value.equals("AA==")&&g.after.get(2).value.equals("/wA=");
        for(int i=0;i<4;i++){
            try{
                switch(i){
                    case 0->king(null);
                    case 1->king("1.234");
                    case 2->gbase("character varying","ff00");
                    default->gbase("bytea","ff0");
                }
                throw new AssertionError();
            }catch(IllegalArgumentException|IllegalStateException expected){}
        }
        System.out.println("PASS decoderbufs numeric, mppdb bytea, truncated, mismatch and scale guards");
    }
}
