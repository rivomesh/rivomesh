package io.github.rivomesh;

import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class JdbcSnapshotRowsTest {
    private final List<String> calls = new ArrayList<>();
    private final TableSchema expected = table();

    private static TableSchema table() {
        var schema = new TableSchema();
        schema.database = "business";
        schema.name = "orders";
        schema.id = "42";
        return schema;
    }

    private Connection connection(boolean failCleanup) {
        return (Connection) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{Connection.class},
                (proxy, method, args) -> {
                    String name = method.getName();
                    if (!name.equals("rollback") && !name.equals("close")) throw new AssertionError(name);
                    calls.add(name);
                    if (failCleanup) throw new SQLException(name);
                    return null;
                });
    }

    @Test void handsTheOriginalTransactionToTheCursorOnlyAfterCheckingTheTable() throws Exception {
        var db = connection(false);
        var cursor = SourceAdapter.Snapshot.positionOnly(null);
        assertSame(cursor, JdbcSnapshotRows.openVerified(db, expected, (read, schema, names) -> {
            assertSame(db, read);
            assertEquals("business", schema);
            assertEquals(List.of("orders"), names);
            calls.add("catalog");
            return List.of(table());
        }, read -> {
            assertSame(db, read);
            calls.add("open");
            return cursor;
        }));
        assertEquals(List.of("catalog", "open"), calls);
    }

    @Test void schemaDriftRollsBackBeforeOpeningTheCursor() {
        var changed = table();
        changed.version++;
        var failure = assertThrows(IllegalStateException.class, () -> JdbcSnapshotRows.openVerified(
                connection(false), expected, (db, schema, names) -> List.of(changed), db -> fail("unexpected cursor")));
        assertEquals("SOURCE_SCHEMA_CHANGED_REQUIRES_PLAN", failure.getMessage());
        assertEquals(List.of("rollback", "close"), calls);
    }

    @Test void preservesCatalogAndCursorErrorsEvenWhenBothCleanupStepsFail() {
        for (boolean catalogFailure : List.of(true, false)) {
            calls.clear();
            var original = new SQLException(catalogFailure ? "catalog" : "open");
            var failure = assertThrows(SQLException.class, () -> JdbcSnapshotRows.openVerified(
                    connection(true), expected, (db, schema, names) -> {
                        if (catalogFailure) throw original;
                        return List.of(table());
                    }, db -> { throw original; }));
            assertSame(original, failure);
            assertEquals(List.of("rollback", "close"), calls);
            assertEquals(calls, java.util.Arrays.stream(failure.getSuppressed()).map(Throwable::getMessage).toList());
        }
    }
}
