package io.github.rivomesh.cdc;

import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;

/** Copies the durable transaction fields without sharing mutable row images with the caller. */
public final class TransactionCopy {
    private TransactionCopy() {}

    public static SourceTransaction header(SourceTransaction source) {
        var copy = new SourceTransaction();
        copy.id = source.id;
        copy.streamGeneration = source.streamGeneration;
        copy.position = source.position;
        copy.kind = source.kind;
        copy.attributes = source.attributes == null ? null : new TreeMap<>(source.attributes);
        // Capture timing is not part of the durable transaction.
        return copy;
    }

    static Change change(Change source) {
        var copy = new Change();
        copy.eventId = source.eventId;
        copy.tableId = source.tableId;
        copy.schemaVersion = source.schemaVersion;
        copy.operation = source.operation;
        copy.rowId = source.rowId;
        copy.sql = source.sql;
        copy.before = row(source.before);
        copy.after = row(source.after);
        copy.attributes = source.attributes == null ? null : new TreeMap<>(source.attributes);
        return copy;
    }

    private static List<Cell> row(List<Cell> source) {
        if (source == null) return null;
        var copy = new ArrayList<Cell>(source.size());
        for (Cell cell : source) {
            var value = new Cell();
            value.present = cell.present;
            value.value = cell.value;
            copy.add(value);
        }
        return copy;
    }
}
