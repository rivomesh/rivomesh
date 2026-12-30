package io.github.rivomesh;

import io.github.rivomesh.api.JdbcWorkspaceWriteProvider.*;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider.Endpoint;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.sql.*;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

class JdbcGridTransactionTest {
    private static final Endpoint ENDPOINT = new Endpoint("host", 1, "db", "user", "", null, null, null);
    private static final Change CHANGE = new Change(Operation.INSERT, null, Map.of(), Map.of());
    private static final List<Parameter> BINDS = List.of(new Parameter(Type.INTEGER,"1"), new Parameter(Type.TEXT,null));
    private final List<String> calls = new ArrayList<>();

    private final class Writer extends JdbcGridTransaction<String> {
        int count = 1;
        SQLWarning warning;
        String failAt;

        @Override public String product() { return "fixture"; }

        private <T> T jdbc(Class<T> type) {
            return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, (proxy, method, args) -> {
                String name = method.getName();
                calls.add(name);
                if (name.equals(failAt)) throw new SQLException("failure","42000");
                return switch (name) {
                    case "executeUpdate" -> count;
                    case "getWarnings" -> warning;
                    case "commit", "close", "rollback" -> null;
                    default -> throw new AssertionError(name);
                };
            }));
        }

        @Override protected void begin(Connection db, Endpoint endpoint, Table table, Identity identity) {
            calls.add("begin");
        }
        @Override protected String verify(Connection db, Table table, Identity identity) {
            String phase = calls.contains("executeUpdate") ? "after" : "before";
            calls.add(phase);
            if (phase.equals(failAt)) throw new Rejection("WORKSPACE_WRITE_DESTINATION_CHANGED");
            return phase;
        }
        @Override protected void apply(Connection db, Table table, String source, Change change,
                                       List<StatementEvidence> evidence) throws SQLException {
            assertEquals("before", source);
            executeMutation(jdbc(PreparedStatement.class), "DML", BINDS, evidence);
        }

        Outcome run(List<Change> changes) {
            return runGrid(ENDPOINT, null, null, changes, () -> {
                calls.add("guard");
                if ("guard".equals(failAt)) throw new IOException();
            }, () -> {
                calls.add("open");
                return jdbc(Connection.class);
            });
        }
    }

    private final Writer writer = new Writer();

    @Test void invalidSizesNeverOpenConnections() {
        assertThrows(Rejection.class, () -> writer.run(List.of()));
        assertThrows(Rejection.class, () -> writer.run(Collections.nCopies(17, CHANGE)));
        assertTrue(calls.isEmpty());
    }

    @Test void checksBracketAllChangesAndGuardImmediatelyPrecedesCommit() {
        var result = writer.run(List.of(CHANGE, CHANGE));
        assertEquals(State.COMMITTED, result.state());
        assertEquals(List.of("open","begin","before","executeUpdate","getWarnings","executeUpdate",
                "getWarnings","after","guard","commit","close"), calls);
        assertEquals(Collections.nCopies(2, new StatementEvidence("DML", BINDS, 1, null)), result.batch());
    }

    @Test void driftOrLostAuthorizationRollsBackBeforeCommit() {
        for (String phase : List.of("before", "after", "guard")) {
            calls.clear();
            writer.failAt = phase;
            var result = writer.run(List.of(CHANGE));
            assertEquals(State.ROLLED_BACK, result.state());
            assertEquals("guard".equals(phase) ? "WORKSPACE_WRITE_REAUTHORIZATION_FAILED"
                    : "WORKSPACE_WRITE_DESTINATION_CHANGED", result.code());
            assertEquals("before".equals(phase) ? 0 : 1, result.batch().size());
            assertEquals(List.of(phase, "rollback", "close"), calls.subList(calls.size()-3, calls.size()));
        }
    }

    @Test void lostCommitReplyCannotBeReportedAsRollback() {
        writer.failAt = "commit";
        var result = writer.run(List.of(CHANGE));
        assertEquals(State.OUTCOME_UNKNOWN, result.state());
        assertEquals(1, result.batch().size());
        assertFalse(calls.contains("rollback"));
        assertEquals("close", calls.getLast());
    }

    @Test void statementFailureRetainsBindOrderAndSqlState() {
        writer.failAt = "executeUpdate";
        var result = writer.run(List.of(CHANGE));
        assertEquals("WORKSPACE_WRITE_DATABASE_ERROR", result.code());
        assertEquals(List.of(new StatementEvidence("DML", BINDS, null, "42000")), result.batch());
        assertTrue(calls.contains("rollback"));
    }

    @Test void unexpectedCountsAndWarningsRejectTheEntireEdit() {
        for (int count : List.of(0, 2, 1)) {
            calls.clear();
            writer.count = count;
            writer.warning = count == 1 ? new SQLWarning() : null;
            var result = writer.run(List.of(CHANGE));
            assertEquals("WORKSPACE_WRITE_ROW_CHANGED", result.code());
            assertEquals(count, result.batch().getFirst().affectedRows());
            assertTrue(calls.contains("rollback"));
            assertFalse(calls.contains("commit"));
        }
    }
}
