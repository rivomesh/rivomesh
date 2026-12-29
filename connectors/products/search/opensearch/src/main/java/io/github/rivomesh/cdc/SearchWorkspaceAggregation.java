package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.api.DataWorkspaceProvider;
import io.github.rivomesh.api.NativeSnapshotProvider.Preview;
import java.time.Instant;
import java.util.*;

/** Run one bounded aggregation over the same index or filtered alias as document browsing. */
final class SearchWorkspaceAggregation {
    private SearchWorkspaceAggregation() {}

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("DATA_WORKSPACE_REQUEST_INVALID");
    }

    static Preview run(OpenSearchHttp api,String index,JsonNode input,int limit) throws Exception {
        DataWorkspaceProvider.allowFields(input,"operation","index","kind","field","term","range");
        var filter=(ObjectNode)input.deepCopy();
        filter.remove(List.of("kind","field"));
        var query=SearchWorkspaceQuery.parse(filter,limit).query();
        var field=SearchWorkspaceQuery.field(input.path("field").asText(""));
        String kind=input.path("kind").asText();
        int count=Math.min(limit,20);
        Map<String,?> aggregation=switch(kind) {
            case "terms" -> Map.of("terms",Map.of("field",field,"size",count));
            case "stats" -> Map.of("stats",Map.of("field",field));
            case "timeline" -> {
                // Explicit ranges keep the bucket count bounded even for multi-valued dates.
                var bounds=input.path("range").path(field);
                if(!bounds.has("gte") || !bounds.has("lt")) throw invalid();
                long start=bounds.get("gte").longValue(),end=bounds.get("lt").longValue();
                var ranges=new ArrayList<Map<String,Long>>();
                int bins=(int)Math.min(count,end-start);
                for(int i=0;i<bins;i++) ranges.add(Map.of("from",start+(end-start)*i/bins,
                        "to",start+(end-start)*(i+1)/bins));
                yield Map.of("date_range",Map.of("field",field,"format","epoch_millis","ranges",ranges));
            }
            default -> throw invalid();
        };
        api.checkWorkspace();
        var response=api.json("POST","/"+index+"/_search?allow_partial_search_results=false",
                Map.of("size",0,"timeout","3s","track_total_hits",false,"query",query,"aggs",Map.of("summary",aggregation)));
        OpenSearchHttp.completeSearch(response);
        var data=response.at("/aggregations/summary");
        if("stats".equals(kind)) {
            var keys=List.of("count","min","max","avg","sum");
            if(!data.path("count").isIntegralNumber()) throw invalid();
            return new Preview(keys,List.of(keys.stream().map(k->data.path(k).asText("—")).toList()),false);
        }
        var buckets=data.path("buckets");
        if(!buckets.isArray() || buckets.size()>count) throw invalid();
        var rows=new ArrayList<List<String>>();
        boolean timeline="timeline".equals(kind);
        for(var bucket:buckets) {
            if(!bucket.path("doc_count").isIntegralNumber()) throw invalid();
            String n=bucket.path("doc_count").asText();
            if(timeline) {
                if(!bucket.path("from").isNumber()||!bucket.path("to").isNumber()) throw invalid();
                rows.add(List.of(Instant.ofEpochMilli(bucket.get("from").longValue()).toString(),
                        Instant.ofEpochMilli(bucket.get("to").longValue()).toString(),n));
            } else rows.add(List.of(Preview.clipCell(bucket.path("key_as_string").asText(bucket.path("key").asText())),n));
        }
        return new Preview(timeline?List.of("from_utc","to_utc","doc_count"):List.of("key","doc_count"),
                List.copyOf(rows),data.path("sum_other_doc_count").asLong()>0);
    }
}
