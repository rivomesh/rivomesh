package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.List;

/** Complete published row images. Legacy arrays remain inserts. */
public final class PublishedRowChange {
    private PublishedRowChange() {}

    public static Change decode(TableSchema table, String event, String json) {
        try {
            var node = Codec.JSON.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS,
                    DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY).readTree(json);
            var change = new Change();
            change.tableId = table.id;
            change.schemaVersion = table.version;
            change.eventId = event;
            if (node.isArray()) {
                change.operation = Change.Operation.INSERT;
                change.after = image(table, node);
            } else {
                if (!node.isObject()) throw gap();
                switch (node.path("op").asText()) {
                    case "I" -> {
                        if (node.size()!=2) throw gap();
                        change.operation = Change.Operation.INSERT;
                        change.after = image(table, node.path("after"));
                    }
                    case "U" -> {
                        if (node.size()!=3) throw gap();
                        change.operation = Change.Operation.UPDATE;
                        change.before = image(table, node.path("before"));
                        change.after = image(table, node.path("after"));
                    }
                    case "D" -> {
                        if (node.size()!=2) throw gap();
                        change.operation = Change.Operation.DELETE;
                        change.before = image(table, node.path("before"));
                    }
                    default -> throw gap();
                }
            }
            change.validate();
            return change;
        } catch (java.io.IOException | IllegalArgumentException invalid) {
            throw gap();
        }
    }

    private static List<Cell> image(TableSchema table, JsonNode row) {
        if (!row.isArray() || row.size()!=table.columns.size()) throw gap();
        var cells = new ArrayList<Cell>();
        for (var value : row) {
            var column = table.columns.get(cells.size());
            if (!value.isTextual() && !(value.isNull() && column.nullable
                    && !table.primaryKey.contains(column.name) && !table.identityKey.contains(column.name))) throw gap();
            cells.add(Cell.value(value.textValue()));
        }
        return cells;
    }

    private static IllegalStateException gap() { return new IllegalStateException("SOURCE_LOG_GAP"); }
}
