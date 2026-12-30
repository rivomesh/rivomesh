package io.github.rivomesh.platform;

import io.github.rivomesh.api.WorkspaceExtension.Column;
import io.github.rivomesh.api.WorkspaceExtension.Origin;
import io.github.rivomesh.api.WorkspaceExtension.Value;

import java.time.Clock;
import java.time.Duration;
import java.util.*;

/** Node-local snapshots. Only Ticket is sent to the browser. Reauthorize before each lookup. */
final class WorkspaceResultReferences {
    record Scope(String tenant, String actor, String session, String connection, String database,
                 String revision, String authorizationRevision) {
        Scope {
            if (List.of(tenant, actor, session, connection, database, revision, authorizationRevision)
                    .stream().anyMatch(String::isBlank)) throw invalid();
        }
    }
    record Ticket(String result, List<String> rows, long expiresAt, List<String> routeHints) {
        Ticket(String result, List<String> rows, long expiresAt) {
            this(result,rows,expiresAt,List.of());
        }
        Ticket {
            routeHints = routeHints == null ? List.of() : List.copyOf(routeHints);
        }
    }
    private record Snapshot(Scope owner, Origin origin, long expiresAt, Map<String,List<Value>> rows) {}
    private static final int MAX_RESULTS = 64, MAX_ROWS = 500, MAX_COLUMNS = 64, MAX_CHARS = 262144;
    private final Map<String,Snapshot> results = new LinkedHashMap<>();
    private final Map<String,Plan> previews = new LinkedHashMap<>();
    record Plan(String planId, int version, long expiresAt, String product, int capabilityVersion,
                String database, String schema, String table, List<WorkspaceBatchPreview.Line> lines,
                String bindingRevision, List<String> availableActions) {
        Plan {
            lines = List.copyOf(lines);
            availableActions = List.copyOf(availableActions);
        }
    }
    private final Clock clock;

    WorkspaceResultReferences(Clock clock) { this.clock = Objects.requireNonNull(clock); }

    NativeSqlWorkspace.Execution bind(NativeSqlWorkspace.Execution execution, Scope scope) {
        try { return bind(execution,rows->issue(scope,rows.origin(),rows.originals())); }
        catch (RuntimeException failure) { throw failure; }
        catch (Exception failure) { throw new IllegalStateException(failure); }
    }

    interface Issuer { Ticket issue(WorkspaceGridProtocol.Rows rows) throws Exception; }

    // Only a known row limit can truncate a result without invalidating its before-images.
    static boolean incomplete(boolean truncated, boolean moreRows, boolean clipped) {
        return clipped || (truncated && !moreRows);
    }

    private static boolean matchesProjection(Origin origin, List<String> names) {
        if (origin == null || origin.denial() != null || names.size() != origin.columns().size()) return false;
        for (int i = 0; i < names.size(); i++)
            if (!names.get(i).equals(origin.columns().get(i).name())) return false;
        return true;
    }

    NativeSqlWorkspace.Execution bind(NativeSqlWorkspace.Execution execution, Issuer issuer) throws Exception {
        if (execution.moreResults() || execution.results().size()!=1) return execution;
        var result = execution.results().getFirst();
        var origin = result.origin();
        if (result.incomplete() || !matchesProjection(origin, result.columns())) return execution;
        try {
            var bound = result.describe(origin,issueRows(issuer,origin,result.rows()));
            return new NativeSqlWorkspace.Execution(List.of(bound),execution.elapsedMillis(),false,
                    execution.automaticLimit(),execution.editActions());
        } catch (IllegalArgumentException invalid) {
            return execution;
        }
    }

    Ticket bind(ConnectionQuery.Result result, Issuer issuer) throws Exception {
        if (incomplete(result.truncated(), result.moreRows(), result.clipped())
                || result.columns().stream().anyMatch(ConnectionQuery.OutputColumn::redacted)) return null;
        var names = result.columns().stream().map(ConnectionQuery.OutputColumn::name).toList();
        if (!matchesProjection(result.origin(), names)) return null;
        return issueRows(issuer,result.origin(),result.rows());
    }

    private static Ticket issueRows(Issuer issuer,Origin origin,List<List<String>> rows) throws Exception {
        var originals = new ArrayList<List<Value>>();
        for (var row : rows) {
            var values = new ArrayList<Value>();
            for (int i=0; i<row.size(); i++) values.add(new Value(i,row.get(i)));
            originals.add(values);
        }
        return issuer.issue(new WorkspaceGridProtocol.Rows(origin,originals));
    }

    synchronized Ticket issue(Scope owner, Origin origin, List<List<Value>> originals) {
        if (origin.denial() != null || !owner.database().equals(origin.database())
                || origin.schema().isBlank() || origin.table().isBlank() || originals.size() > MAX_ROWS
                || origin.columns().size() > MAX_COLUMNS
                || origin.columns().stream().filter(Column::key).count() != 1) throw invalid();
        int key = -1;
        var names = new HashSet<String>();
        for (int i = 0; i < origin.columns().size(); i++) {
            var column = origin.columns().get(i);
            if (column.ordinal() != i || column.name().isBlank() || !names.add(column.name())) throw invalid();
            if (column.key()) {
                if (column.writable()) throw invalid();
                key = i;
            }
        }
        var keys = new HashSet<String>();
        var rows = new LinkedHashMap<String,List<Value>>();
        int remaining = MAX_CHARS;
        for (var original : originals) {
            var row = List.copyOf(original);
            if (row.size() != origin.columns().size()) throw invalid();
            for (int i = 0; i < row.size(); i++) {
                var value = row.get(i);
                if (value.ordinal() != i) throw invalid();
                if (value.value() != null && (remaining -= value.value().length()) < 0) throw invalid();
            }
            var identity = row.get(key).value();
            if (identity == null || !keys.add(identity)) throw invalid();
            rows.put(UUID.randomUUID().toString(), row);
        }
        long now = clock.millis();
        results.values().removeIf(r -> r.expiresAt() <= now);
        if (results.size() >= MAX_RESULTS) results.remove(results.keySet().iterator().next());
        previews.keySet().retainAll(results.keySet());
        String result = UUID.randomUUID().toString();
        long expires = now + Duration.ofMinutes(5).toMillis();
        results.put(result, new Snapshot(owner, origin, expires, Map.copyOf(rows)));
        return new Ticket(result, List.copyOf(rows.keySet()), expires);
    }

    synchronized Origin origin(Scope current, String result) {
        var snapshot = results.get(result);
        if (snapshot == null || snapshot.expiresAt() <= clock.millis() || !snapshot.owner().equals(current))
            throw invalid();
        return snapshot.origin();
    }

    synchronized List<Value> resolve(Scope current, Origin verified, String result, String row) {
        var snapshot = results.get(result);
        if (snapshot == null || snapshot.expiresAt() <= clock.millis() || !snapshot.owner().equals(current)
                || !snapshot.origin().equals(verified) || row == null || !snapshot.rows().containsKey(row)) throw invalid();
        return snapshot.rows().get(row);
    }

    synchronized Plan preview(Scope scope, io.github.rivomesh.api.WorkspaceExtension.Planner planner,
                              com.fasterxml.jackson.databind.JsonNode input) {
        var preview = WorkspaceBatchPreview.compile(this,scope,planner,input);
        String result = input.get("result").textValue();
        var prior = previews.get(result);
        var descriptor = planner.descriptor();
        var plan = new Plan(UUID.randomUUID().toString(),prior==null?1:Math.incrementExact(prior.version()),
                results.get(result).expiresAt(),descriptor.product(),descriptor.version(),
                preview.database(),preview.schema(),preview.table(),preview.lines(),null,List.of());
        previews.put(result,plan);
        return plan;
    }

    synchronized Plan authorize(Scope scope,String result,Plan preview,String bindingRevision,
                                Set<WorkspacePlanAdmission.Path> actions) {
        var current = requirePlan(scope,result,preview.planId(),preview.version());
        if (current.bindingRevision()!=null || bindingRevision==null || bindingRevision.isBlank()) throw invalid();
        var bound = new Plan(current.planId(),current.version(),current.expiresAt(),current.product(),
                current.capabilityVersion(),current.database(),current.schema(),current.table(),current.lines(),
                bindingRevision,actions.stream().map(Enum::name).sorted().toList());
        previews.put(result,bound);
        return bound;
    }

    synchronized String resultForPlan(Scope scope, String planId, int version) {
        for (var entry : previews.entrySet()) {
            if (entry.getValue().planId().equals(planId)) {
                requirePlan(scope,entry.getKey(),planId,version);
                return entry.getKey();
            }
        }
        throw invalid();
    }

    synchronized Plan requirePlan(Scope scope,String result,String planId,int version) {
        origin(scope,result);
        var plan = previews.get(result);
        if (plan==null || !plan.planId().equals(planId) || plan.version()!=version) throw invalid();
        return plan;
    }

    synchronized void revoke(Scope scope) {
        results.values().removeIf(r -> r.owner().equals(scope));
        previews.keySet().retainAll(results.keySet());
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("WORKSPACE_RESULT_INVALID");
    }
}
