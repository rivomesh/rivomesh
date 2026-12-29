package io.github.rivomesh;

import io.github.rivomesh.api.WorkspaceExtension;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import io.github.rivomesh.api.JdbcWorkspaceWriteProvider;
import io.github.rivomesh.api.JdbcWorkspaceWriteProvider.Type;
import java.sql.Types;
import java.util.*;

/** Pure template compiler. The caller supplies a freshly verified origin and stored before image. */
abstract class PgGridPlan implements WorkspaceExtension.Planner {
    private static IllegalArgumentException invalid() { return new IllegalArgumentException("INVALID_CHANGE"); }

    private static Type type(Column column) {
        return switch (column.jdbcType()) {
            case Types.BIGINT -> Type.BIGINT;
            case Types.INTEGER, Types.SMALLINT -> Type.INTEGER;
            case Types.VARCHAR, Types.NVARCHAR, Types.LONGVARCHAR, Types.ARRAY, Types.TIMESTAMP -> Type.TEXT;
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
        if (column.jdbcType()==Types.SMALLINT) Short.parseShort(value);
        if (column.jdbcType()==Types.TIMESTAMP) {
            if (!value.matches("[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]{1,6})?"))
                throw invalid();
            try {
                if (java.time.LocalDateTime.parse(value.replace(' ', 'T')).getYear()==0) throw invalid();
            } catch (java.time.DateTimeException e) { throw invalid(); }
        }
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

    void nativeCasts(Column column,Map<String,String> casts) {}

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
        for (String name : after.keySet()) {
            var column = columns.get(name);
            if (!column.writable() && !(insert && column.insertOnly())) throw invalid();
        }
        // This describes a template only. Execution must separately verify the live connection binding.
        var table = new JdbcWorkspaceWriteProvider.Table(origin.schema(),origin.table(),key.name(),type(key),types,true);
        var operation = JdbcWorkspaceWriteProvider.Operation.valueOf(change.action().name());
        var casts = new HashMap<String,String>();
        for (var column : origin.columns()) {
            nativeCasts(column,casts);
            if (column.jdbcType()==Types.TIMESTAMP) casts.put(column.name(),"timestamp");
            if (column.jdbcType()==Types.SMALLINT) casts.put(column.name(),"int2");
        }
        var mutation = PgWorkspaceStatements.mutation(table,new JdbcWorkspaceWriteProvider.Change(operation,identity,after,before),casts);
        return new Statement(mutation.sql(),mutation.bindings().stream().map(binding ->
                new Value(columns.get(binding.column()).ordinal(),binding.parameter().value())).toList());
    }
}
