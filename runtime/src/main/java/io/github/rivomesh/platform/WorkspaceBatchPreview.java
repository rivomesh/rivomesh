package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.WorkspaceExtension.*;
import java.util.*;

/** Pure planning against one authenticated snapshot. No JDBC handle or SQL input. */
final class WorkspaceBatchPreview {
    record Line(Action action, String handle, List<Value> before, List<Value> after, Statement statement) {}
    record Preview(String database, String schema, String table, List<Line> lines) {}

    static Preview compile(WorkspaceResultReferences references, WorkspaceResultReferences.Scope scope,
                           Planner planner, JsonNode input) {
        exact(input,"revision","database","role","result","changes");
        if (!scope.database().equals(text(input,"database")) || !scope.revision().equals(text(input,"revision")))
            throw invalid();
        String result = text(input,"result");
        var origin = references.origin(scope,result);
        var changes = input.get("changes");
        if (!changes.isArray() || changes.isEmpty() || changes.size()>Math.min(200,planner.descriptor().rowLimit()))
            throw invalid();
        int key = origin.columns().stream().filter(Column::key).findFirst().orElseThrow().ordinal();
        var handles = new HashSet<String>();
        var keys = new HashSet<String>();
        var lines = new ArrayList<Line>();
        for (var item : changes) {
            Action action;
            try { action = Action.valueOf(text(item,"action")); }
            catch (IllegalArgumentException unsupported) { throw invalid(); }
            if (!planner.descriptor().actions().contains(action)) throw invalid();
            boolean insert = action == Action.INSERT;
            String field = insert ? "temporaryId" : "row";
            exact(item,"action",field,"fields");
            String handle = text(item,field);
            if (!handles.add(handle) || insert && !handle.matches("new-[1-9][0-9]{0,9}")) throw invalid();
            List<Value> before = insert ? List.of() : references.resolve(scope,origin,result,handle);
            var fields = item.get("fields");
            if (!fields.isArray() || fields.size()>origin.columns().size()
                    || (action==Action.DELETE)!=fields.isEmpty()) throw invalid();
            var after = new ArrayList<Value>();
            var used = new HashSet<Integer>();
            for (var entry : fields) {
                exact(entry,"ordinal","value");
                var index = entry.get("ordinal");
                var value = entry.get("value");
                if (!index.isInt() || index.intValue()<0 || index.intValue()>=origin.columns().size()
                        || !used.add(index.intValue()) || !value.isNull() && !value.isTextual()) throw invalid();
                var column = origin.columns().get(index.intValue());
                if (!column.writable() && !(insert && (column.key() || column.insertOnly()))) throw invalid();
                after.add(new Value(index.intValue(),value.textValue()));
            }
            String identity = (insert ? after : before).stream().filter(v->v.ordinal()==key)
                    .filter(v->v.value()!=null).findFirst().orElseThrow(WorkspaceBatchPreview::invalid).value();
            if (!keys.add(identity)) throw invalid();
            var change = new Change(action,before,after);
            Statement plan;
            try { plan = planner.compile(origin,change); }
            catch (IllegalArgumentException unsupported) { throw invalid(); }
            lines.add(new Line(action,handle,before,change.after(),plan));
        }
        return new Preview(origin.database(),origin.schema(),origin.table(),List.copyOf(lines));
    }

    static String text(JsonNode input,String name) {
        var value = input.path(name);
        if (!value.isTextual() || value.textValue().isBlank() || value.textValue().length()>512) throw invalid();
        return value.textValue();
    }

    private static void exact(JsonNode input,String... names) {
        if (!input.isObject() || input.size()!=names.length) throw invalid();
        for (var name : names) if (!input.has(name)) throw invalid();
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("WORKSPACE_BATCH_INVALID");
    }
}
