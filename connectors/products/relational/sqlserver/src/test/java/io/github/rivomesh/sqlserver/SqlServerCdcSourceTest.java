package io.github.rivomesh.sqlserver;

import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.Change;
import org.junit.jupiter.api.Test;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class SqlServerCdcSourceTest {
    private static final String COMMIT = "00000001000000ff0001";

    @Test void mergesTablesInCommandOrderAndPairsUpdateImages() {
        var changes = SqlServerCdcSource.changes(COMMIT, List.of(
                row("tags", 4, 3, 1, "same"),
                row("orders", 3, 1, 4, "next"),
                row("orders", 3, 1, 3, "previous"),
                row("invoices", 2, 9, 2, "new")), 3);
        assertEquals(List.of("invoices", "orders", "tags"), changes.stream().map(change -> change.tableId).toList());
        assertEquals(List.of(Change.Operation.INSERT, Change.Operation.UPDATE, Change.Operation.DELETE),
                changes.stream().map(change -> change.operation).toList());
        assertEquals(List.of(Cell.value("previous")), changes.get(1).before);
        assertEquals(List.of(Cell.value("next")), changes.get(1).after);
        assertEquals("mssql:" + COMMIT + ":1", changes.get(1).eventId);
    }

    @Test void rejectsAnIncompleteOrConflictingNativeOrderingKey() {
        var before = row("orders", 3, 1, 3, "old");
        var different = row("tags", 3, 1, 4, "new");
        assertEquals("SQLSERVER_CDC_UPDATE_PAIR_MISSING", assertThrows(IllegalStateException.class,
                () -> SqlServerCdcSource.changes(COMMIT, List.of(before), 10)).getMessage());
        assertEquals("SQLSERVER_CDC_UPDATE_PAIR_INVALID", assertThrows(IllegalStateException.class,
                () -> SqlServerCdcSource.changes(COMMIT, List.of(before, different), 10)).getMessage());
        var first = row("orders", 3, 1, 2, "new");
        var conflicting = row("orders", 3, 1, 2, "same key");
        assertEquals("SQLSERVER_CDC_DUPLICATE_ORDER_KEY", assertThrows(IllegalStateException.class,
                () -> SqlServerCdcSource.changes(COMMIT, List.of(first, conflicting), 10)).getMessage());
    }

    private static SqlServerCdcSource.Row row(String table, int command, int sequence, int operation, String value) {
        return new SqlServerCdcSource.Row(table, command, "%020x".formatted(sequence), operation, List.of(Cell.value(value)));
    }
}
