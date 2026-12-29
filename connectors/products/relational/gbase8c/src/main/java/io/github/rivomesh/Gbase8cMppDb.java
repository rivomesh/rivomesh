package io.github.rivomesh;

import io.github.rivomesh.cdc.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;
import static io.github.rivomesh.PgSlotProtocol.require;

/** mppdb_decoding emits SQL literals inside JSON. Do not evaluate expressions. */
final class Gbase8cMppDb implements PgSlotProtocol {
    @Override public boolean supportsOid(String oid){
        return PgSlotProtocol.super.supportsOid(oid)||"17".equals(oid);
    }
    public String route(){return "GBASE8C_MPPDB_V1";}
    public String plugin(){return "mppdb_decoding";}
    public String headFunction(){return "pg_current_xlog_insert_location";}
    public String confirmedColumn(){return "confirmed_flush";}
    public boolean binary(){return false;}
    private List<Cell> image(TableSchema table,JsonNode row,String prefix){
        var names=row.required(prefix+"_name");
        var types=row.required(prefix+"_type");
        var values=row.required(prefix+"_val");
        require(names.isArray() && types.isArray() && values.isArray() && names.size()==types.size() && names.size()==values.size());
        if(names.isEmpty())return null;
        require(names.size()==table.columns.size());
        var result=new ArrayList<Cell>();
        for(int i=0;i<names.size();i++){
            var c=table.columns.get(i);
            String oid=table.properties.get("pg.oid."+c.name);
            require(supportsOid(oid));
            boolean integer=oid.equals("23");
            require(c.name.equals(names.get(i).textValue()) && (integer?"integer":oid.equals("17")?"bytea":"character varying").equals(types.get(i).textValue()));
            String v=values.get(i).textValue();
            if(values.get(i).isNull()||"null".equalsIgnoreCase(v)){
                require(c.nullable);
                v=null;
            }else if(oid.equals("17")){
                require(v!=null && v.length()>=4 && v.startsWith("'\\x") && v.endsWith("'"));
                v=v.substring(1,v.length()-1);
            }else if(integer){
                require(Integer.toString(Integer.parseInt(v)).equals(v));
            }else{
                require(v!=null && v.length()>=2 && v.startsWith("'") && v.endsWith("'") && v.indexOf('\\')<0);
                String literal=v.substring(1,v.length()-1);
                v=literal.replace("''","'");
                require(literal.equals(v.replace("'","''")));
            }
            result.add(PgTextValues.value(c,v));
        }
        return result;
    }
    public List<Change> decode(TableSchema table,List<Frame> frames)throws Exception{
        String xid=frames.getFirst().xid();
        require(xid.matches("[0-9]+") && frames.size()>=3 && frames.getFirst().data().equals("BEGIN "+xid));
        require(frames.getLast().data().matches("COMMIT "+xid+" [(]at [^)]+[)] CSN [0-9]+"));
        var changes=new ArrayList<Change>();
        for(var frame:frames.subList(1,frames.size()-1)){
            JsonNode row=Codec.JSON.readTree(frame.data());
            require((table.database+"."+table.name).equals(row.required("table_name").textValue()));
            var op=Change.Operation.valueOf(row.required("op_type").textValue());
            require(Set.of(Change.Operation.INSERT,Change.Operation.UPDATE,Change.Operation.DELETE).contains(op));
            changes.add(PgSlotProtocol.change(table,op,image(table,row,"old_keys"),image(table,row,"columns")));
        }
        return changes;
    }
}
