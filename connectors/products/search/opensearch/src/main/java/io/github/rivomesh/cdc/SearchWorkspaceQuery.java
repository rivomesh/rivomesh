package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.DataWorkspaceProvider;
import java.util.*;

/** Structured filters only. No caller-provided scripts, endpoints or raw request bodies. */
record SearchWorkspaceQuery(int from, int size, Map<String,?> query, List<?> sort) {
    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("DATA_WORKSPACE_REQUEST_INVALID");
    }

    private static int number(JsonNode input,String key,int fallback,int min,int max) {
        if (!input.has(key)) return fallback;
        var v=input.get(key);
        if (!v.isIntegralNumber() || !v.canConvertToInt() || v.intValue()<min || v.intValue()>max) throw invalid();
        return v.intValue();
    }

    static String field(String name) {
        if (!name.matches("[A-Za-z@][A-Za-z0-9_.@-]{0,127}")) throw invalid();
        return name;
    }

    static SearchWorkspaceQuery parse(JsonNode input,int limit) {
        DataWorkspaceProvider.allowFields(input,"operation","index","term","from","size","range","sort");
        int size=number(input,"size",Math.min(20,limit),1,Math.min(50,limit));
        int from=number(input,"from",0,0,1000);
        List<?> order=List.of("_doc");
        if (input.has("sort")) {
            var sort=input.get("sort");
            if(!sort.isObject() || sort.size()!=1) throw invalid();
            var entry=sort.fields().next();
            String direction=entry.getValue().asText();
            if(!Set.of("asc","desc").contains(direction)) throw invalid();
            order=List.of(Map.of(field(entry.getKey()),direction),"_doc");
        }
        var filters=new ArrayList<Map<String,?>>();
        if (input.has("term")) {
            var term=input.get("term");
            if(!term.isObject() || term.size()!=1) throw invalid();
            var entry=term.fields().next();
            var v=entry.getValue();
            if(!(v.isBoolean() || v.isIntegralNumber() && v.canConvertToLong()
                    || v.isTextual() && v.textValue().length()<=512)) throw invalid();
            filters.add(Map.of("term",Map.of(field(entry.getKey()),v)));
        }
        if(input.has("range")) {
            var range=input.get("range");
            if(!range.isObject() || range.size()!=1) throw invalid();
            var entry=range.fields().next();
            var bounds=entry.getValue();
            if(!bounds.isObject()) throw invalid();
            DataWorkspaceProvider.allowFields(bounds,"gte","lt");
            var times=new LinkedHashMap<String,Long>();
            for(String key:List.of("gte","lt")) if(bounds.has(key)) {
                var v=bounds.get(key);
                if(!v.isIntegralNumber() || !v.canConvertToLong() || v.longValue()<0 || v.longValue()>253402300799999L) throw invalid();
                times.put(key,v.longValue());
            }
            if(times.isEmpty() || times.getOrDefault("gte",-1L)>=times.getOrDefault("lt",Long.MAX_VALUE)) throw invalid();
            var dateRange=new LinkedHashMap<String,Object>(times);
            dateRange.put("format","epoch_millis");
            filters.add(Map.of("range",Map.of(field(entry.getKey()),dateRange)));
        }
        Map<String,?> query=filters.isEmpty()?Map.of("match_all",Map.of()):filters.size()==1?filters.getFirst():Map.of("bool",Map.of("filter",filters));
        return new SearchWorkspaceQuery(from,size,query,order);
    }
}
