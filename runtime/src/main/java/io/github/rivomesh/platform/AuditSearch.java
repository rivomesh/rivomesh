package io.github.rivomesh.platform;

import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

final class AuditSearch {
    static final List<String> FILTERS=List.of("from","to","actor","node","task","connection","action","outcome","code","request");
    private static final int SCAN_LIMIT=500;

    @FunctionalInterface
    interface Pages {
        Map<String,Object> page(long after,long through,int limit) throws AuditStore.Unavailable;
    }

    private AuditSearch() {}

    static Map<String,Object> search(Pages pages,long after,long through,int limit,Map<String,String> filters)
            throws AuditStore.Unavailable {
        Instant from=instant(filters.get("from")),to=instant(filters.get("to"));
        if (from!=null&&to!=null&&from.isAfter(to)) throw invalid();
        for (String name:FILTERS.subList(2,FILTERS.size())) {
            String value=filters.get(name);
            if (value!=null&&!value.matches("[A-Za-z0-9][A-Za-z0-9_.-]{0,127}")) throw invalid();
        }
        var retained=pages.page(after,through,SCAN_LIMIT);
        long start=number(retained,"after"),end=number(retained,"through"),scanned=start;
        var matching=new ArrayList<Map<?,?>>();
        for (Object value:(List<?>)retained.get("events")) {
            var event=(Map<?,?>)value;
            scanned=number(event,"sequence");
            if (matches(event,filters,from,to)) matching.add(event);
            if (matching.size()==limit) break;
        }
        var report=new LinkedHashMap<String,Object>();
        report.put("storeId",retained.get("storeId"));
        report.put("events",matching);
        report.put("after",start);
        report.put("through",end);
        report.put("next",scanned<end?scanned:null);
        report.put("filtered",true);
        return report;
    }

    private static boolean matches(Map<?,?> event,Map<String,String> f,Instant from,Instant to) {
        var sql=event.get("sql") instanceof Map<?,?> fields?fields:Map.of();
        String request=f.get("request");
        Instant at=Instant.parse(event.get("at").toString());
        return (from==null||!at.isBefore(from))&&(to==null||!at.isAfter(to))
                && same(f.get("actor"),event.get("actorId"))
                && (same(f.get("node"),event.get("nodeId"))||same(f.get("node"),event.get("originNodeId"))||same(f.get("node"),sql.get("executor")))
                && same(f.get("task"),event.get("taskId"))
                && same(f.get("connection"),event.get("subjectId")) && (f.get("connection")==null||connectionEvent(event))
                && same(f.get("action"),event.get("action"))
                && (same(f.get("outcome"),event.get("status"))||same(f.get("outcome"),sql.get("outcome")))
                && same(f.get("code"),event.get("code"))
                && (same(request,event.get("correlation"))||same(request,event.get("clientRequestHash"))
                    ||request!=null&&same(AuditStore.hash(request),event.get("clientRequestHash")));
    }

    private static boolean connectionEvent(Map<?,?> event) {
        String action=Objects.toString(event.get("action"),"");
        return action.contains("CONNECTION")||action.contains("NATIVE_SQL")||action.contains("WORKSPACE_WRITE");
    }

    private static boolean same(String expected,Object actual) {
        return expected==null||expected.equals(actual);
    }

    private static long number(Map<?,?> map,String key) {
        return ((Number)map.get(key)).longValue();
    }

    private static Instant instant(String value) {
        try { return value==null?null:Instant.parse(value); }
        catch (DateTimeParseException invalid) { throw invalid(); }
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("AUDIT_QUERY_INVALID");
    }
}
