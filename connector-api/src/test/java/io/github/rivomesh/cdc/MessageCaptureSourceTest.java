package io.github.rivomesh.cdc;

import io.github.rivomesh.api.SourcePosition;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class MessageCaptureSourceTest {
    private record Offset(int value) implements MessageCaptureSource.Position<Offset> {
        public SourcePosition encode() { return new SourcePosition(1, "TEST", "queue", Map.of("offset", "" + value)); }
        public Offset initial() { return new Offset(0); }
        public boolean includes(String id) { return id.equals("tx-" + value); }
        public boolean covers(Offset required) { return value >= required.value; }
    }

    private static final class Queue extends MessageCaptureSource.OrderedQueue<Offset> {
        boolean closed;
        Queue() { super("messages", "TEST_"); }
        public String type() { return "TEST"; }
        protected String readIdentity() { return "queue"; }
        protected Exception translated(Exception error) { return error; }
        protected TableSchema table() {
            var table = new TableSchema();
            table.id = "messages";
            return table;
        }
        public SourcePosition position() { return new Offset(3).encode(); }
        protected Offset decode(SourcePosition p) { return new Offset(Integer.parseInt(p.getPayload().get("offset"))); }
        public void checkTopology(SourcePosition p, List<SourcePosition> dependencies) {
            checkQueueIdentity("queue", p, dependencies, offset -> "queue");
        }
        protected Reader reader(Offset durable, Receiver receiver) {
            return new Reader() {
                public void start() {
                    assertEquals(new Offset(3), durable);
                    assertDoesNotThrow(Queue.this::close);
                }
                public void check() {}
                public void close() { closed = true; }
            };
        }
    }

    @Test void registersBeforeStartingAndKeepsOriginSeparateFromResumePosition() throws Exception {
        var source = new Queue();
        var table = source.discover().getFirst();
        assertEquals("TEST_BASELINE_REQUIRED", assertThrows(IllegalStateException.class, () -> source.snapshot(table)).getMessage());
        source.stream(source.position(), tx -> fail());
        assertTrue(source.closed);
        try (var snapshot = source.snapshot(table)) {
            assertEquals(new Offset(0).encode(), snapshot.baseline());
            assertTrue(snapshot.next(1).isEmpty());
        }
        table.id = "other";
        assertThrows(IllegalStateException.class, () -> source.snapshot(table));
        assertFalse(source.covers(null, source.position()));
        assertFalse(source.includes(null, "tx-3"));
        assertTrue(source.includes(source.position(), "tx-3"));
        assertTrue(source.covers(source.position(), new Offset(2).encode()));
        assertEquals("TEST_SCOPE_WITHOUT_JOURNAL", assertThrows(IllegalStateException.class,
                () -> source.validateFailover(null, List.of(source.position()))).getMessage());
        assertEquals("TEST_DEPENDENCY_CHANGED", assertThrows(IllegalStateException.class,
                () -> source.validateFailover(source.position(), List.of(new Offset(4).encode()))).getMessage());
    }
}
