package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;

/** The publisher maintains one head and one immutable record per sequence. */
public abstract class PublishedBatchFeed implements PublishedAppendSource.Feed {
    public static final String PROTOCOL="PUBLISHED_BATCH_V1";
    @Override public String protocol(){return PROTOCOL;}
    protected abstract JsonNode fetch(TableSchema table,String record)throws Exception;

    private JsonNode read(TableSchema table,String key)throws Exception{
        var body=fetch(table,key);
        if(body==null||!table.id.equals(body.path("tableId").textValue()))throw gap();
        return body;
    }
    @Override public List<List<String>> head(TableSchema table)throws Exception{
        var head=read(table,"head");
        if(!head.path("epoch").isTextual()||!head.path("sequence").isIntegralNumber())throw gap();
        return List.of(List.of(head.get("epoch").textValue(),head.get("sequence").asText()));
    }
    @Override public List<List<String>> rows(TableSchema table,String epoch,long sequence,int limit)throws Exception{
        var body=read(table,epoch+"-"+sequence);
        var changes=body.path("changes");
        if(!changes.isArray()||changes.isEmpty()||changes.size()>=limit)throw gap();
        List<List<String>> rows=new ArrayList<>();
        for(var event:changes){
            rows.add(List.of(String.valueOf(rows.size()+1),String.valueOf(changes.size()),Codec.encode(event)));
        }
        return rows;
    }
    private static IllegalStateException gap(){return new IllegalStateException("SOURCE_LOG_GAP");}
}
