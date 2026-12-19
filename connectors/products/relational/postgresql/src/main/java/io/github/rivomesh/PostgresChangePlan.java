package io.github.rivomesh;

import io.github.rivomesh.api.WorkspaceExtension;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import io.github.rivomesh.api.JdbcWorkspaceWriteProvider;
import io.github.rivomesh.api.JdbcWorkspaceWriteProvider.Type;
import java.sql.Types;
import java.util.*;

/** Pure template compiler. The caller supplies a freshly verified origin and stored before image. */
public final class PostgresChangePlan implements WorkspaceExtension.Planner {
    @Override public Descriptor descriptor() {
        return new Descriptor(PostgresqlTargetProvider.PRODUCT, "change.plan", 1, View.TABLE,
                Set.of(Action.INSERT,Action.UPDATE,Action.DELETE), 200);
    }

    private static IllegalArgumentException invalid() { return new IllegalArgumentException("INVALID_CHANGE"); }

    private static Type type(Column column) {
        return switch (column.jdbcType()) {
            case Types.BIGINT -> Type.BIGINT;
            case Types.INTEGER -> Type.INTEGER;
            case Types.VARCHAR -> Type.TEXT;
            default -> throw invalid();
        };
    }

    private static JsonNode node(Column column, String value) {
        var json = JsonNodeFactory.instance;
        if (value == null) {
            if (column.key()) throw invalid();
            return json.nullNode();
        }
        if (value.length()>8192 || value.indexOf(0)>=0) throw invalid();
        JsonNode node = switch (type(column)) {
            case INTEGER -> json.numberNode(Integer.parseInt(value));
            case BIGINT -> json.numberNode(Long.parseLong(value));
            case TEXT -> json.textNode(value);
            default -> throw invalid();
        };
        if (!node.asText().equals(value)) throw invalid();
        return node;
    }

    private static Map<String,JsonNode> fields(Origin origin,List<Value> values,boolean update) {
        var fields = new HashMap<String,JsonNode>();
        for (var value : values) {
            int index = value.ordinal();
            if (index < 0 || index >= origin.columns().size()) throw invalid();
            var column = origin.columns().get(index);
            if (index!=column.ordinal() || update && (column.key() || !column.writable())
                    || fields.put(column.name(),node(column,value.value()))!=null) throw invalid();
        }
        return fields;
    }

    @Override public Statement compile(Origin origin, Change change) {
        if (origin.denial()!=null) throw invalid();
        var columns = new HashMap<String,Column>();
        var types = new HashMap<String,Type>();
        Column key = null;
        for (var column : origin.columns()) {
            if (columns.put(column.name(),column)!=null) throw invalid();
            if (column.key()) {
                if (key!=null || type(column)==Type.TEXT) throw invalid();
                key = column;
            } else types.put(column.name(),type(column));
        }
        boolean insert = change.action()==Action.INSERT;
        if (key==null || insert && !change.before().isEmpty() || !insert && change.before().size()!=columns.size()
                || (change.action()==Action.DELETE)!=change.after().isEmpty()) throw invalid();
        var before = fields(origin,change.before(),false);
        var after = fields(origin,change.after(),!insert);
        JsonNode identity = (insert ? after : before).remove(key.name());
        if (identity==null) throw invalid();
        for (String name : after.keySet()) if (!columns.get(name).writable()) throw invalid();
        // This describes a template only. Execution must separately verify the actual writer profile.
        var table = new JdbcWorkspaceWriteProvider.Table(origin.schema(),origin.table(),key.name(),type(key),types,true);
        var operation = JdbcWorkspaceWriteProvider.Operation.valueOf(change.action().name());
        var mutation = PgWorkspaceStatements.mutation(table,new JdbcWorkspaceWriteProvider.Change(operation,identity,after,before));
        return new Statement(mutation.sql(),mutation.bindings().stream().map(binding ->
                new Value(columns.get(binding.column()).ordinal(),binding.parameter().value())).toList());
    }
}
