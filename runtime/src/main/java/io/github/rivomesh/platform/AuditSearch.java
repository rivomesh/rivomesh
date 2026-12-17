package io.github.rivomesh.platform;

import java.io.IOException;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

final class AuditSearch {
    static final List<String> FILTERS=List.of("from","to","actor","actorName","node","task","connection","action","outcome","code","request","type");
    static final String TASK_REQUEST_PREFIX = "POST_TASK_ACTION_";
    private static final int SCAN_LIMIT=500;
    private static final Set<String> ROUTINE_READS = Set.of("GET_SESSION", "GET_TASKS", "GET_CLUSTER_TASKS",
            "GET_TASK_CATALOG", "GET_NODES", "GET_CAPABILITIES", "GET_CONNECTION_REGISTRY", "GET_SESSION_POLICY",
            "GET_AUDIT_READ", "GET_CLUSTER_AUDIT", "POST_SESSION_ACTIVITY");

    @FunctionalInterface
    interface Pages {
        Map<String,Object> page(long after,long through,int limit) throws AuditStore.Unavailable;
    }

    private AuditSearch() {}

    private static Map<?,?> context(Map<?,?> event) {
        if (event.get("migrationAnchor") instanceof Map<?,?> envelope
                && envelope.get(AuditStore.EVENT_CONTEXT) instanceof Map<?,?> details) return details;
        return Map.of();
    }

    static Map<String,Object> withContext(Map<String,Object> page, Map<String,String> names) {
        if (!(page.get("events") instanceof List<?> events)) return page;
        var displayPage = new LinkedHashMap<>(page);
        displayPage.put("events", events.stream().map(value -> {
            if (!(value instanceof Map<?,?> event)) return value;
            var details = context(event);
            var displayEvent = new LinkedHashMap<Object,Object>(event);
            if (details.get(AuditStore.ACTOR_NAME) instanceof String name) {
                displayEvent.put("actorDisplayName", name);
                displayEvent.put("actorNameSource", "EVENT");
            } else if (event.get("actorId") instanceof String actor && names.containsKey(actor)) {
                displayEvent.put("actorDisplayName", names.get(actor));
                displayEvent.put("actorNameSource", "CURRENT_DIRECTORY");
            }
            if (details.get(AuditStore.AUTHORIZATION_CHANGE) instanceof Map<?,?> change)
                displayEvent.put("authorizationChange", change);
            return displayEvent;
        }).toList());
        return displayPage;
    }

    static Map<String,Object> search(Pages pages,long after,long through,int limit,Map<String,String> filters)
            throws AuditStore.Unavailable {
        Instant from=instant(filters.get("from")),to=instant(filters.get("to"));
        validateFilters(filters, from, to);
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

    record Position(Instant at, long sequence) implements Comparable<Position> {
        static Position of(AuditStore.Event event) {
            return new Position(Instant.parse(event.at), event.sequence);
        }

        @Override public int compareTo(Position other) {
            int time = at.compareTo(other.at);
            return time == 0 ? Long.compare(sequence, other.sequence) : time;
        }
    }

    record EventRow(Position position, Map<String,Object> event) {}

    record History(String storeId, long anchor, long last, Integer retention) {}

    private record Cursor(String storeId, long anchor, long through, Position before) {
        static Cursor parse(String value, History history) {
            if (value == null) return new Cursor(history.storeId(), history.anchor(), history.last(), null);
            try {
                String[] fields = value.split("~", -1);
                if (fields.length != 5) throw invalid();
                long anchor = Long.parseLong(fields[1]);
                long through = Long.parseLong(fields[2]);
                long sequence = Long.parseLong(fields[3]);
                if (anchor < 0 || through <= anchor || sequence <= anchor || sequence > through) throw invalid();
                return new Cursor(fields[0], anchor, through, new Position(Instant.parse(fields[4]), sequence));
            } catch (NumberFormatException | DateTimeParseException failure) {
                throw invalid();
            }
        }

        String next(Position position) {
            return storeId + "~" + anchor + "~" + through + "~" + position.sequence() + "~" + position.at();
        }
    }

    @FunctionalInterface
    interface Timeline {
        List<EventRow> read(long through, Position before, int limit) throws Exception;
    }

    static Map<String,Object> dateOrder(History history, Timeline timeline, String before, int limit,
                                        Map<String,String> filters) throws Exception {
        return dateOrder(history,timeline,before,limit,filters,null);
    }

    static Map<String,Object> dateOrder(History history, Timeline timeline, String before, int limit,
                                        Map<String,String> filters, AuditProjection scope) throws Exception {
        Instant from = instant(filters.get("from")), to = instant(filters.get("to"));
        validateFilters(filters, from, to);
        if (scope != null && before != null) before = scope.open(history.storeId(),before);
        var cursor = Cursor.parse(before, history);
        if (!history.storeId().equals(cursor.storeId()) || cursor.through() > history.last() || cursor.anchor() > history.anchor())
            throw new TaskService.Conflict("AUDIT_HISTORY_CHANGED");
        if (cursor.through() < history.anchor()) throw new TaskService.Conflict("AUDIT_HISTORY_EXPIRED");

        var matching = new ArrayList<Map<String,Object>>();
        var position = cursor.before();
        if (to != null) {
            var upperTime = new Position(to, Long.MAX_VALUE);
            if (position == null || position.compareTo(upperTime) > 0) position = upperTime;
        }
        Position lastMatch = null;
        boolean more = false;
        scan:
        while (cursor.through() > history.anchor()) {
            // Most requests need a single batch, with one extra row to check for another page.
            int count = scope == null && filters.isEmpty() ? Math.min(128, limit + 1 - matching.size()) : 256;
            var rows = timeline.read(cursor.through(), position, count);
            for (var row : rows) {
                if (row.position().sequence() <= history.anchor() || row.position().sequence() > cursor.through()
                        || position != null && row.position().compareTo(position) >= 0)
                    throw new IOException("AUDIT_TIME_INDEX_INVALID");
                if (from != null && row.position().at().isBefore(from)) break scan;
                if ((scope == null || scope.includes(row.event())) && matches(row.event(), filters, from, to)) {
                    if (matching.size() == limit) {
                        more = true;
                        break scan;
                    }
                    lastMatch = row.position();
                    matching.add(scope == null ? row.event() : scope.summary(row.event()));
                }
                position = row.position();
            }
            if (rows.size() < count) break;
        }
        var result = new LinkedHashMap<String,Object>();
        if (scope != null) {
            result.put("events",matching);
            result.put("next",more ? scope.seal(history.storeId(),cursor.next(lastMatch)) : null);
            result.put("retentionAdvanced",history.anchor() > cursor.anchor());
            return result;
        }
        result.put("storeId", history.storeId());
        result.put("events", matching);
        result.put("after", history.anchor());
        result.put("through", cursor.through());
        result.put("retentionEvents", history.retention());
        result.put("retentionAdvanced", history.anchor() > cursor.anchor());
        result.put("next", more ? cursor.next(position) : null);
        result.put("filtered", !filters.isEmpty());
        return result;
    }

    private static void validateFilters(Map<String,String> filters, Instant from, Instant to) {
        if (from != null && to != null && from.isAfter(to)) throw invalid();
        String type = filters.get("type");
        if (type != null && !Set.of("SQL_EXECUTION", "OPERATION", "WORKSPACE_CHANGE").contains(type)) throw invalid();
        for (String name : FILTERS.subList(2, FILTERS.size())) {
            String value = filters.get(name);
            if (value == null) continue;
            if ("actorName".equals(name)) {
                if (value.isBlank() || !AccountGrants.validName(value)) throw invalid();
            } else if (!value.matches("[A-Za-z0-9][A-Za-z0-9_.-]{0,127}")) throw invalid();
        }
    }

    private static boolean matches(Map<?,?> event,Map<String,String> f,Instant from,Instant to) {
        var sql=event.get("sql") instanceof Map<?,?> fields?fields:Map.of();
        String request=f.get("request");
        Instant at=Instant.parse(event.get("at").toString());
        return (from==null||!at.isBefore(from))&&(to==null||!at.isAfter(to))
                && matchesType(f.get("type"), event, sql)
                && same(f.get("actor"),event.get("actorId"))
                && matchesActorName(f.get("actorName"), event)
                && (same(f.get("node"),event.get("nodeId"))||same(f.get("node"),event.get("originNodeId"))||same(f.get("node"),sql.get("executor")))
                && same(f.get("task"),event.get("taskId"))
                && same(f.get("connection"),event.get("subjectId")) && (f.get("connection")==null||connectionEvent(event))
                && matchesAction(f.get("action"),event.get("action"))
                && (same(f.get("outcome"),event.get("status"))||same(f.get("outcome"),sql.get("outcome")))
                && same(f.get("code"),event.get("code"))
                && (same(request,event.get("correlation"))||same(request,event.get("clientRequestHash"))
                    ||request!=null&&same(AuditStore.hash(request),event.get("clientRequestHash")));
    }

    private static boolean matchesActorName(String filter, Map<?,?> event) {
        if (filter == null) return true;
        return context(event).get(AuditStore.ACTOR_NAME) instanceof String name
                && name.toLowerCase(java.util.Locale.ROOT).contains(filter.strip().toLowerCase(java.util.Locale.ROOT));
    }

    static boolean sqlExecution(Object statement, Object elapsedMillis) {
        return statement != null && elapsedMillis != null;
    }

    static boolean workspaceChange(Object kind, Object action, Object httpStatus) {
        return "WORKSPACE_WRITE_FINISHED".equals(kind)
                || httpStatus instanceof Number status && status.intValue() >= 400
                && "HTTP_END".equals(kind) && Objects.toString(action, "").contains("WORKSPACE_WRITE");
    }

    private static boolean matchesType(String type, Map<?,?> event, Map<?,?> sql) {
        if ("SQL_EXECUTION".equals(type)) return sqlExecution(sql.get("statement"), sql.get("elapsedMillis"));
        if ("WORKSPACE_CHANGE".equals(type))
            return workspaceChange(event.get("kind"), event.get("action"), event.get("httpStatus"));
        if (!"OPERATION".equals(type)) return true;
        if ("HTTP_BEGIN".equals(event.get("kind"))) return false;
        if (event.get("httpStatus") instanceof Number status && status.intValue() >= 400) return true;
        return !ROUTINE_READS.contains(Objects.toString(event.get("action"), ""));
    }

    private static boolean matchesAction(String expected, Object value) {
        if (same(expected, value)) return true;
        if (!(value instanceof String action) || !action.startsWith(TASK_REQUEST_PREFIX)) return false;
        return "POST_TASK_ACTION".equals(expected) || action.substring(TASK_REQUEST_PREFIX.length()).equals(expected);
    }

    private static boolean connectionEvent(Map<?,?> event) {
        String action=Objects.toString(event.get("action"),"");
        return !action.endsWith("CONNECTION_STATUS_ACCESS")
                && (action.contains("CONNECTION")||action.contains("NATIVE_SQL")||action.contains("WORKSPACE_WRITE"));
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
