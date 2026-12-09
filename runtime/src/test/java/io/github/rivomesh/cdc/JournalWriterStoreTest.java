package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JournalStoreProvider;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JournalWriterStoreTest {
    private static final String ASSIGNMENT = "12345678-1234-1234-1234-123456789123";
    private static final String CLOCK = "writer_fixture_epoch_millis()";
    private static final JournalWriterAssignment.CutProof CUT = new JournalWriterAssignment.CutProof(
            "a".repeat(64), "b".repeat(64), List.of("target"), true,
            new JournalWriterAssignment.ManagedCut("original", Codec.sha256(ASSIGNMENT), 3, 5, "c".repeat(64)));

    @Test void controlCutUsesTheBoundStoreClock() {
        var reachedCutSql = new SQLException("cut query reached");
        Connection connection = (Connection) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{Connection.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "getAutoCommit" -> false;
                    case "prepareStatement" -> {
                        assertTrue(((String) args[0]).contains(CLOCK));
                        throw reachedCutSql;
                    }
                    default -> throw new AssertionError(method.getName());
                });
        var failure = assertThrows(SQLException.class, () -> JournalWriterAssignment.verifyManagedControlCut(
                connection, new WriterStore(connection), "sync_log", "task", ASSIGNMENT, CUT));
        assertSame(reachedCutSql, failure);
    }

    @Test void splitStoreRejectsAConnectionThatTheBoundStoreDoesNotSupport() {
        Connection connection = (Connection) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{Connection.class}, (proxy, method, args) -> {
                    if (method.getName().equals("getAutoCommit")) return false;
                    throw new AssertionError(method.getName());
                });
        String next = "fedcba98-1234-1234-1234-123456789123";
        var failure = assertThrows(IllegalStateException.class, () -> JournalWriterAssignment.parkExternalRecipient(
                connection, new WriterStore(null), "sync_log", "task", ASSIGNMENT, CUT, next, "candidate"));
        assertEquals("HANDOFF_MANAGED_PLACEMENT_INVALID", failure.getMessage());
    }

    private record WriterStore(Connection acceptedConnection) implements JournalStoreProvider {
        @Override public Profile profile() { return new Profile("WRITER_FIXTURE", "WRITER_FIXTURE_V1"); }
        @Override public boolean supportsWriterAssignment() { return true; }
        @Override public boolean supportsWriterConnection(Connection connection) { return connection == acceptedConnection; }
        @Override public String writerEpochMillisExpression() { return CLOCK; }
        @Override public Observation inspect(Connection connection) { throw new AssertionError("inspect"); }
        @Override public void requireCurrentLayout(Connection connection, String namespace) { throw new AssertionError("layout"); }
    }
}
