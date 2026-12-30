package io.github.rivomesh;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.TableSchema;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class JdbcSnapshotSourceTest {
    private static final SourcePosition START = new SourcePosition(1, "FIXTURE", "cluster", Map.of("system","one"));
    private static final SourcePosition OTHER = new SourcePosition(1, "FIXTURE", "cluster", Map.of("system","two"));

    private static final class Fixture extends JdbcSnapshotSource {
        final List<String> calls = new ArrayList<>();
        Connection opened;
        boolean moved;

        Fixture() { super(List.of("b", "a"), Map.of("b", List.of("orders"))); }
        @Override public String type() { return START.getSourceType(); }
        @Override protected SourcePosition baseline() { return START; }
        @Override protected Connection begin() throws SQLException {
            calls.add("begin");
            if (moved) throw new SQLException("identity changed");
            opened = (Connection) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{Connection.class},
                    (proxy, method, args) -> {
                        if (!method.getName().equals("close")) throw new AssertionError(method.getName());
                        calls.add("close");
                        return null;
                    });
            return opened;
        }
        @Override protected List<TableSchema> tables(Connection db, String schema, List<String> names) {
            assertSame(opened, db);
            calls.add(schema + names);
            var table = new TableSchema();
            table.database = schema;
            table.name = names.isEmpty() ? "all" : names.getFirst();
            return List.of(table);
        }
        @Override protected Snapshot rows(Connection db, TableSchema table) {
            assertSame(opened, db);
            calls.add("cursor");
            return Snapshot.positionOnly(START);
        }
        @Override public void requireSeparateDatabase(String driver, String url, String user, String password) {
            throw new AssertionError("unexpected connection");
        }
    }

    @Test void discoveryUsesConfiguredOrderAndOneTransactionThenSnapshotRechecksJustOneTable() throws Exception {
        var source = new Fixture();
        var tables = source.discover();
        assertEquals(List.of("begin", "b[orders]", "a[]", "close"), source.calls);
        assertEquals(List.of("orders", "all"), tables.stream().map(t -> t.name).toList());
        assertThrows(UnsupportedOperationException.class, tables::clear);
        source.calls.clear();
        try (var cursor = source.snapshot(tables.getFirst())) {
            assertEquals(START, cursor.baseline());
            assertEquals(List.of("begin", "b[orders]", "cursor"), source.calls);
        }
    }

    @Test void positionChecksRejectStaleDependenciesAndRefreshTheIdentity() throws SQLException {
        var source = new Fixture();
        assertTrue(source.covers(START, START));
        assertFalse(source.covers(OTHER, START));
        assertFalse(source.covers(START, OTHER));
        assertTrue(source.calls.isEmpty());
        source.validateFailover(null, List.of(START));
        assertEquals("FIXTURE_SOURCE_POSITION_CHANGED", assertThrows(IllegalStateException.class,
                () -> source.validateFailover(OTHER, List.of())).getMessage());
        assertEquals("FIXTURE_SOURCE_POSITION_CHANGED", assertThrows(IllegalStateException.class,
                () -> source.checkTopology(START, List.of(START, OTHER))).getMessage());
        assertEquals(List.of("begin", "close", "begin", "close", "begin", "close"), source.calls);
        source.moved = true;
        assertThrows(SQLException.class, () -> source.checkTopology(START, List.of()));
        assertFalse(source.includes(START, "tx"));
        assertEquals("FIXTURE_SOURCE_SNAPSHOT_ONLY", assertThrows(UnsupportedOperationException.class,
                () -> source.stream(START, tx -> fail("snapshot only"))).getMessage());
    }

    @Test void failedSetupKeepsTheOriginalFailureAndSuppressesCloseErrors() throws Exception {
        var closing = new SQLException("close");
        var db = (Connection) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{Connection.class},
                (proxy, method, args) -> {
                    assertEquals("close", method.getName());
                    throw closing;
                });
        assertSame(db, JdbcSnapshotSource.beginChecked(db, opened -> assertSame(db, opened)));
        var setup = new SQLException("setup");
        assertSame(setup, assertThrows(SQLException.class, () -> JdbcSnapshotSource.beginChecked(db, opened -> { throw setup; })));
        assertArrayEquals(new Throwable[]{closing}, setup.getSuppressed());
        var invalid = new IllegalStateException("identity");
        assertSame(invalid, assertThrows(IllegalStateException.class,
                () -> JdbcSnapshotSource.beginChecked(db, opened -> { throw invalid; })));
        assertArrayEquals(new Throwable[]{closing}, invalid.getSuppressed());
    }
}
