package io.github.rivomesh;

import com.fasterxml.jackson.databind.*;
import io.github.rivomesh.cdc.*;
import java.nio.ByteBuffer;
import io.github.rivomesh.cdc.PartitionCommitBuffer.Event;
import java.util.*;

final class TiOpenProtocol {

    private static final ObjectMapper JSON=new ObjectMapper()
        .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
        .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static IllegalArgumentException invalid(){return new IllegalArgumentException("TICDC_INVALID_FRAME");}
    private static JsonNode frame(ByteBuffer b)throws Exception{
        if(b.remaining()<8)throw invalid();
        long size=b.getLong();
        if(size<0||size>b.remaining()||size>4194304)throw invalid();
        if(size==0)return null;
        byte[] bytes=new byte[(int)size];
        b.get(bytes);
        var node=JSON.readTree(bytes);
        if(node==null||!node.isObject())throw invalid();
        return node;
    }
    static List<Event<Change>> decode(TableSchema table,byte[] key,byte[] value)throws Exception{
        if(key==null||value==null||key.length<=8)throw invalid();
        var keys=ByteBuffer.wrap(key);
        var values=ByteBuffer.wrap(value);
        if(keys.getLong()!=1)throw invalid();
        var events=new ArrayList<Event<Change>>();
        while(keys.hasRemaining()){
            var k=frame(keys);
            var v=frame(values);
            if(k==null||!k.path("ts").isIntegralNumber()||!k.path("ts").canConvertToLong()||!k.path("t").isInt())throw invalid();
            long ts=k.get("ts").longValue();
            if(ts<=0)throw invalid();
            if(k.get("t").intValue()==3&&v==null){
                events.add(new Event<>(ts,null));
                continue;
            }
            if(k.get("t").intValue()!=1||v==null||!table.database.equals(k.path("scm").textValue())
                ||!table.name.equals(k.path("tbl").textValue()))throw invalid();
            var change=new Change();
            change.tableId=table.id;
            change.schemaVersion=table.version;
            if(v.has("d")&&v.size()==1){
                change.operation=Change.Operation.DELETE;
                change.before=image(table,v.get("d"));
            }else if(v.has("u")&&v.size()==(v.has("p")?2:1)){
                change.operation=v.has("p")?Change.Operation.UPDATE:Change.Operation.INSERT;
                if(v.has("p"))change.before=image(table,v.get("p"));
                change.after=image(table,v.get("u"));
            }else throw invalid();
            events.add(new Event<>(ts,change));
        }
        if(values.hasRemaining())throw invalid();
        return events;
    }
    private static List<Cell> image(TableSchema table,JsonNode image){
        if(!image.isObject()||image.size()!=table.columns.size())throw invalid();
        var result=new ArrayList<Cell>();
        for(var col:table.columns){
            var field=image.path(col.name);
            var val=field.path("v");
            int type=switch(table.properties.get("mysql.type."+col.name)){
                case "bigint"->8;
                case "int"->3;
                case "smallint"->2;
                case "mediumint"->9;
                case "tinyint"->1;
                case "varchar","varbinary"->15;
                case "datetime"->12;
                case "bit"->16;
                default->throw invalid();
            };
            if(!field.path("t").isInt() || field.get("t").intValue()!=type || val.isMissingNode())throw invalid();
            if(val.isNull()){
                if(!col.nullable)throw invalid();
                result.add(Cell.value(null));
                continue;
            }
            if(type==15 || type==12){
                if(!val.isTextual())throw invalid();
                String text=val.textValue();
                if(type==12){
                    if(!text.matches("[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}\\.[0-9]{6}"))throw invalid();
                    java.time.LocalDateTime.parse(text.replace(' ','T'));
                }else if(col.type==TableSchema.Type.BYTES){
                    if(!field.path("f").isIntegralNumber() || (field.get("f").longValue()&1)==0)throw invalid();
                    byte[] bytes=unquote(text);
                    if(bytes.length>col.length)throw invalid();
                    text=Base64.getEncoder().encodeToString(bytes);
                }
                result.add(Cell.value(text));
            }else{
                if(!val.isIntegralNumber())throw invalid();
                var n=val.bigIntegerValue();
                if(type==16 || col.type==TableSchema.Type.UINT64){
                    if(n.signum()<0 || n.bitLength()>(type==16?3:64))throw invalid();
                }else if(!val.canConvertToLong())throw invalid();
                result.add(Cell.value(n.toString()));
            }
        }
        return result;
    }

    // TiCDC binary strings are Go-quoted inside JSON. A \xFF escape is one byte, not UTF-8 U+00FF.
    private static byte[] unquote(String s){
        var out=new java.io.ByteArrayOutputStream();
        for(int i=0;i<s.length();){
            int c=s.codePointAt(i);
            i+=Character.charCount(c);
            if(c=='\\'){
                if(i==s.length())throw invalid();
                char escape=s.charAt(i++);
                int digits=switch(escape){case 'x'->2;case 'u'->4;case 'U'->8;default->0;};
                if(digits>0){
                    if(i+digits>s.length() || !s.substring(i,i+digits).matches("[0-9a-fA-F]+"))throw invalid();
                    c=Integer.parseInt(s,i,i+digits,16);
                    i+=digits;
                    if(escape=='x'){out.write(c);continue;}
                }else c=switch(escape){
                    case 'a'->7;case 'b'->8;case 'f'->12;case 'n'->10;case 'r'->13;case 't'->9;
                    case 'v'->11;case '"','\\'->escape;default->throw invalid();
                };
            }
            if(c>=0xd800 && c<=0xdfff)throw invalid();
            out.writeBytes(Character.toString(c).getBytes(java.nio.charset.StandardCharsets.UTF_8));
        }
        return out.toByteArray();
    }
}
