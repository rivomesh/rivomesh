package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;

/** Each immutable feed document is a whole batch. Real-time GET avoids refresh-order races. */
record SearchChangeFeed(OpenSearchHttp server) implements PublishedAppendSource.Feed {
    static final String PROTOCOL="DOCUMENT_FEED_V1";
    public String protocol(){return PROTOCOL;}

    private JsonNode get(TableSchema table,String id)throws Exception {
        String feed="rm_feed_"+table.name;
        var result=server.json("GET","/"+feed+"/_doc/"+id,null);
        var body=result.path("_source");
        if(!feed.equals(result.path("_index").textValue()) || !id.equals(result.path("_id").textValue())
                || !table.id.equals(body.path("tableId").textValue()))throw gap();
        return body;
    }

    public List<List<String>> head(TableSchema table)throws Exception {
        var head=get(table,"head");
        if(!head.path("epoch").isTextual()||!head.path("sequence").isIntegralNumber())throw gap();
        return List.of(List.of(head.get("epoch").textValue(),head.get("sequence").asText()));
    }

    public List<List<String>> rows(TableSchema table,String epoch,long sequence,int limit)throws Exception {
        var changes=get(table,epoch+"-"+sequence).path("changes");
        if(!changes.isArray()||changes.isEmpty()||changes.size()>=limit)throw gap();
        List<List<String>> rows=new ArrayList<>();
        for(var event:changes){
            String op=event.path("op").asText();
            if(!event.isObject()||event.size()!=("U".equals(op)?3:2))throw gap();
            var image=Codec.JSON.createObjectNode().put("op",op);
            for(String side:List.of("before","after")){
                if(!event.has(side))continue;
                var value=event.get(side);
                String id=value.path("id").textValue();
                if(id==null||id.isEmpty()||!value.path("document").isObject())throw gap();
                String body=Codec.encode(value.get("document"));
                if(body.getBytes(java.nio.charset.StandardCharsets.UTF_8).length>262144)throw gap();
                var shape=SearchDefinition.from(table);
                image.putArray(side).add(shape==null?id:SearchDefinition.key(shape.routed(),id,value.path("routing").textValue())).add(body);
            }
            rows.add(List.of(String.valueOf(rows.size()+1),String.valueOf(changes.size()),Codec.encode(image)));
        }
        return rows;
    }
    private static IllegalStateException gap(){return new IllegalStateException("SOURCE_LOG_GAP");}
}
