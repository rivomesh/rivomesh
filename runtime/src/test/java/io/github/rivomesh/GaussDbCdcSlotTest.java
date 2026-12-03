package io.github.rivomesh;

import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class GaussDbCdcSlotTest {
    @Test void restoresFromTheDurableCommitWhenSqlAcknowledgementIsInterrupted() throws Exception {
        var server = new SlotServer();
        var slot = new GaussDbCdcSlot(server.connect(), "orders_slot", "42");
        var writes = new ArrayList<Long>();
        assertEquals(16, slot.claim());
        server.disconnectOnAdvance = true;
        var error = assertThrows(SQLException.class, () -> GaussDbSqlDecoding.apply(slot.peek(100), 16, 16, 100,
                transaction -> writes.add(transaction.commitLsn()), lsn -> slot.advance(16, lsn)));
        assertEquals("08006", error.getSQLState());
        assertEquals(List.of(48L), writes);
        assertEquals(16, slot.confirmed());
        var reopened = new GaussDbCdcSlot(server.connect(), "orders_slot", "42");
        long start = reopened.claim();
        assertEquals(48, GaussDbSqlDecoding.apply(reopened.peek(100), start, 48, 100,
                transaction -> writes.add(transaction.commitLsn()), lsn -> reopened.advance(start, lsn)));
        assertEquals(List.of(48L), writes);
        assertEquals(48, reopened.confirmed());
        assertEquals(List.of("claim", "peek", "advance", "claim", "peek", "advance"), server.operations);
    }

    @Test void rejectsWrongDatabaseAndChecksObservedPositionBeforeSendingAdvance() throws Exception {
        var server = new SlotServer();
        var wrong = new GaussDbCdcSlot(server.connect(), "orders_slot", "43");
        assertEquals("GAUSSDB_CDC_SLOT_PROFILE_MISMATCH",
                assertThrows(IllegalStateException.class, wrong::confirmed).getMessage());
        var slot = new GaussDbCdcSlot(server.connect(), "orders_slot", "42");
        assertEquals("GAUSSDB_CDC_SLOT_CHANGED_BEFORE_ACK",
                assertThrows(IllegalStateException.class, () -> slot.advance(0x20, 0x30)).getMessage());
        assertEquals(List.of(), server.operations);
    }

    @Test void centralizedBUsesTheOlderSlotCatalogAndBindsTheSelectedTables() throws Exception {
        var server = new SlotServer();
        server.selectedTables = "sales.orders,sales.payments";
        var slot = new GaussDbCdcSlot(server.connect(), "orders_slot", "42", server.selectedTables, true);
        assertEquals(16, slot.claim());
        assertEquals(2, slot.peek(10).size());
        assertTrue(server.inspectSql.contains("dummy_standby"));
        assertTrue(server.peekSql.contains("'white-table-list'"));
        assertTrue(!server.peekSql.contains("'decode-style'"));
        server.nonLocal = true;
        assertEquals("GAUSSDB_CDC_SLOT_PROFILE_MISMATCH",
                assertThrows(IllegalStateException.class, slot::confirmed).getMessage());
    }

    @Test void sqlAsciiDnPeekValidatesTextBeforeDecodingOrAcknowledging() throws Exception {
        var server = new SlotServer();
        server.selectedTables = "sales.orders";
        var slot = new GaussDbCdcSlot(server.connect(), "orders_slot", "42", server.selectedTables, false, true);
        assertEquals(2, slot.peek(10).size());
        assertTrue(server.peekSql.contains("pg_catalog.convert_from(pg_catalog.convert_to(data,'SQL_ASCII'),'UTF8')"));
        server.invalidEncoding = true;
        assertEquals("22021", assertThrows(SQLException.class, () -> slot.peek(10)).getSQLState());
        assertEquals(16, slot.confirmed());
        assertEquals(List.of("peek", "peek"), server.operations);
    }

    @Test void aCsnSlotCannotUseItsRetainedWalPositionAsAnLsnStart() {
        var server = new SlotServer();
        server.csn = "31100712";
        server.confirmed = null;
        var slot = new GaussDbCdcSlot(server.connect(), "orders_slot", "42", "sales.orders");
        assertEquals("GAUSSDB_CDC_SLOT_REQUIRES_LSN",
                assertThrows(IllegalStateException.class, slot::confirmed).getMessage());
        assertEquals(List.of(), server.operations);
        assertEquals(List.of("PREPARE_DEDICATED_GAUSS_LSN_SLOT", "REVIEW_NEW_BASELINE"),
                CaptureRecoveryReview.actions("GAUSSDB_CDC_SLOT_REQUIRES_LSN", "SOURCE_CONNECT", "GAUSSDB",
                        "GAUSSDB_CDC_SLOT_PROFILE_MISMATCH"));
    }

    @Test void discoversInitialCsnOnlyWhenAllPrimarySlotsAgree() throws Exception {
        var query = proxy(Statement.class, (instance, method, args) -> {
            assertEquals("executeQuery", method.getName());
            String sql = (String) args[0];
            if (sql.startsWith("SELECT node_name::text")) return rows(new Object[] {"dn1"}, new Object[] {"dn2"});
            assertTrue(sql.startsWith("EXECUTE DIRECT ON DATANODES"));
            assertTrue(sql.contains("''rm_orders_cn'',''missing_dn'',''divergent'',''active_slot''"));
            return rows(
                    new Object[] {"dn1", "rm_orders_cn", "9223372036854775810", false, "0/10"},
                    new Object[] {"dn2", "rm_orders_cn", "9223372036854775810", false, "0/11"},
                    new Object[] {"dn1", "missing_dn", "101", false, "0/10"},
                    new Object[] {"dn1", "divergent", "101", false, "0/10"},
                    new Object[] {"dn2", "divergent", "102", false, "0/10"},
                    new Object[] {"dn1", "active_slot", "101", false, "0/10"},
                    new Object[] {"dn2", "active_slot", "101", true, "0/10"});
        });
        var observed = GaussDbCnSlots.observeInitialCsns(query, List.of("rm_orders_cn", "missing_dn", "divergent", "active_slot"));
        assertEquals(Map.of(
                "rm_orders_cn", new GaussDbCnSlots.SlotObservation("9223372036854775810", null),
                "missing_dn", new GaussDbCnSlots.SlotObservation(null, "GAUSSDB_CDC_CN_DN_SLOTS_UNVERIFIED"),
                "divergent", new GaussDbCnSlots.SlotObservation(null, "GAUSSDB_SLOT_PROBE_CSN_MISMATCH"),
                "active_slot", new GaussDbCnSlots.SlotObservation(null, "GAUSSDB_SLOT_PROBE_ACTIVE")), observed);
    }

    @Test void coordinatorPlaceholderStillRequiresAllPrimarySlotsAndTheirOriginalCsn() throws Exception {
        var slot = new GaussDbCnSlots("rm_orders_cn", 101L, List.of("dn1", "dn2"));
        assertTrue(slot.check(coordinator(null, "101"), 101L, true, false));
        assertEquals("GAUSSDB_CDC_CN_DN_SLOTS_UNVERIFIED", assertThrows(IllegalStateException.class,
                () -> slot.check(coordinator(null, null), 101L, true, true)).getMessage());
        assertEquals("GAUSSDB_CDC_START_SLOT_MISMATCH", assertThrows(IllegalStateException.class,
                () -> slot.check(coordinator("100", "101"), 101L, true, true)).getMessage());
        var failure = assertThrows(GaussDbCnSlots.SlotAhead.class,
                () -> slot.check(coordinator(null, "102"), 101L, true, true));
        assertEquals("GAUSSDB_CDC_SLOT_AHEAD_OF_JOURNAL", failure.getMessage());
        var evidence = new GaussDbCnSlots.PositionEvidence("rm_orders_cn", "dn2", "101", "102", true);
        assertEquals(evidence, FailureDiagnostics.context("SOURCE_CONNECT", failure.getMessage(), null, failure).gaussSlotPosition());
    }

    @Test void readOnlyPrimaryReviewShowsTheAheadNodeAndPartialResults() {
        var slot = new GaussDbCnSlots("rm_orders_cn", 101L, List.of("dn1", "dn2"));
        var review = slot.inspectPrimaries(coordinator(null, "102"), 101L);
        assertEquals(2, review.expectedNodes());
        assertEquals(List.of(
                new GaussDbCnSlots.PrimarySlot("dn1", "101", false, "0/10", false),
                new GaussDbCnSlots.PrimarySlot("dn2", "102", false, "0/11", true)), review.nodes());
        assertNull(review.code());
        assertEquals("GAUSSDB_CDC_CN_DN_SLOTS_UNVERIFIED",
                slot.inspectPrimaries(coordinator(null, null), 101L).code());
        var denied = slot.inspectPrimaries(coordinator(null, null, "42501"), 101L);
        assertEquals(GaussDbCnSlots.DN_CHECK_DENIED, denied.code());
        assertEquals("42501", denied.sqlState());
    }

    @Test void acceptedRiskOnlyAllowsPermissionDeniedOnThePrimaryDnQuery() throws Exception {
        var slot = new GaussDbCnSlots("rm_orders_cn",101L,List.of("dn1","dn2"));
        assertEquals(GaussDbCnSlots.DN_CHECK_DENIED,assertThrows(SQLException.class,() ->
                slot.check(coordinator(null,null,"42501"),101L,true,false)).getMessage());
        assertEquals(false,slot.check(coordinator(null,null,"42501"),101L,true,true));
        assertTrue(slot.check(coordinator(null,"101"),101L,true,true));
        assertEquals("GAUSSDB_CDC_START_SLOT_MISMATCH",assertThrows(IllegalStateException.class,() ->
                slot.check(coordinator("100",null,"42501"),101L,true,true)).getMessage());
        assertEquals("GAUSSDB_CDC_CN_DN_CHECK_UNSUPPORTED",assertThrows(SQLException.class,() ->
                slot.check(coordinator(null,null,"0A000"),101L,true,true)).getMessage());
        assertEquals("08006",assertThrows(SQLException.class,() ->
                slot.check(coordinator(null,null,"08006"),101L,true,true)).getSQLState());
    }

    private static Connection coordinator(String cnCsn, String secondDnCsn) {
        return coordinator(cnCsn,secondDnCsn,null);
    }

    private static Connection coordinator(String cnCsn, String secondDnCsn, String deniedSqlState) {
        return proxy(Connection.class, (instance, method, args) -> switch (method.getName()) {
            case "prepareStatement" -> proxy(PreparedStatement.class, (statement, command, values) -> switch (command.getName()) {
                case "executeQuery" -> rows(new Object[] {cnCsn, false});
                case "setString", "setQueryTimeout", "close" -> null;
                default -> throw new AssertionError(command);
            });
            case "createStatement" -> proxy(Statement.class, (statement, command, values) -> switch (command.getName()) {
                case "executeQuery" -> {
                    if (deniedSqlState != null) throw new SQLException("primary DN query failed",deniedSqlState);
                    Object[] first = {"dn1", "rm_orders_cn", "101", false, "0/10"};
                    yield secondDnCsn == null ? rows(first)
                            : rows(first, new Object[] {"dn2", "rm_orders_cn", secondDnCsn, false, "0/11"});
                }
                case "setQueryTimeout", "close" -> null;
                default -> throw new AssertionError(command);
            });
            default -> throw new AssertionError(method);
        });
    }

    private static final class SlotServer {
        final List<String> operations = new ArrayList<>();
        String confirmed = "0/10", csn;
        boolean disconnectOnAdvance;
        boolean nonLocal, invalidEncoding;
        String selectedTables, inspectSql, peekSql;

        Connection connect() {
            return proxy(Connection.class, (instance, method, args) -> switch (method.getName()) {
                case "prepareStatement" -> statement((String) args[0]);
                case "createStatement" -> proxy(Statement.class, (query, command, values) -> switch (command.getName()) {
                    case "execute" -> false;
                    case "close" -> null;
                    default -> throw new AssertionError(command);
                });
                case "setAutoCommit", "rollback", "close" -> null;
                default -> throw new AssertionError(method.getName());
            });
        }

        private PreparedStatement statement(String sql) {
            Map<Integer, Object> parameters = new HashMap<>();
            return proxy(PreparedStatement.class, (instance, method, args) -> switch (method.getName()) {
                case "setString", "setLong" -> { parameters.put((int) args[0], args[1]); yield null; }
                case "setQueryTimeout", "setFetchSize", "close" -> null;
                case "executeQuery" -> execute(sql, parameters);
                default -> throw new AssertionError(method.getName());
            });
        }

        private ResultSet execute(String sql, Map<Integer, Object> parameters) throws SQLException {
            if (sql.contains("pg_try_advisory_lock")) {
                operations.add("claim");
                return rows(new Object[] {true});
            }
            assertEquals("orders_slot", parameters.get(1));
            if (sql.contains("pg_get_replication_slots")) {
                inspectSql = sql;
                return rows(new Object[] {"mppdb_decoding","logical","42",false,"0/08",confirmed,csn,nonLocal});
            }
            if (sql.contains("pg_logical_slot_peek_changes")) {
                operations.add("peek");
                peekSql = sql;
                assertEquals(selectedTables, parameters.get(2));
                if (invalidEncoding) throw new SQLException("invalid UTF8 fixture", "22021");
                return "0/10".equals(confirmed)
                        ? rows(new Object[] {"0/12","21","BEGIN 21"}, new Object[] {"0/30","21","COMMIT 21 CSN 101"})
                        : rows();
            }
            if (sql.contains("pg_replication_slot_advance")) {
                operations.add("advance");
                if (disconnectOnAdvance) {
                    disconnectOnAdvance = false;
                    throw new SQLException("connection interrupted", "08006");
                }
                confirmed = (String) parameters.get(2);
                return rows(new Object[] {"orders_slot",confirmed});
            }
            throw new AssertionError(sql);
        }
    }

    private static ResultSet rows(Object[]... values) {
        return proxy(ResultSet.class, new InvocationHandler() {
            int index = -1;
            boolean wasNull;

            @Override public Object invoke(Object instance, java.lang.reflect.Method method, Object[] args) {
                return switch (method.getName()) {
                    case "next" -> ++index < values.length;
                    case "close" -> null;
                    case "wasNull" -> wasNull;
                    case "getString", "getBoolean" -> {
                        Object value = values[index][(int) args[0] - 1];
                        wasNull = value == null;
                        yield method.getName().equals("getBoolean") ? Boolean.TRUE.equals(value) : (String) value;
                    }
                    default -> throw new AssertionError(method.getName());
                };
            }
        });
    }

    private static <T> T proxy(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler));
    }
}
