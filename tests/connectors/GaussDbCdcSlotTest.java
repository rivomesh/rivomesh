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
import static org.junit.jupiter.api.Assertions.assertFalse;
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

    @Test void appliesTheTaskTimeoutToSlotReadsAndAcknowledgmentsWithoutChangingThePositionOnCancellation() throws Exception {
        var server = new SlotServer();
        var slot = new GaussDbCdcSlot(server.connect(), "orders_slot", "42", null, false, false, 60);
        assertEquals(16, slot.claim());
        server.cancelPeek = true;
        var cancelled = assertThrows(GaussDbCdcSlot.QueryInterrupted.class, () -> slot.peek(100));
        assertEquals("57014", cancelled.getSQLState());
        assertEquals(60, cancelled.timeoutSeconds);
        assertEquals(GaussDbCdcSlot.READ_INTERRUPTED, PipelineEngine.sourceErrorCode(cancelled));
        assertEquals(16, slot.confirmed());
        server.cancelAdvance = true;
        var unconfirmed = assertThrows(GaussDbCdcSlot.QueryInterrupted.class, () -> slot.advance(16, 48));
        assertEquals(GaussDbCdcSlot.ACK_INTERRUPTED, PipelineEngine.sourceErrorCode(unconfirmed));
        assertEquals(60, unconfirmed.timeoutSeconds);
        assertEquals(16, slot.confirmed());
        assertEquals(List.of(15, 15, 60, 15, 15, 60, 15), server.timeouts);
        assertEquals(List.of("claim", "peek", "advance"), server.operations);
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

    @Test void verifiesDnRenameAgainstTheSameUnacknowledgedCommitAndBothNames() throws Exception {
        var server = new SlotServer();
        server.selectedTables = "sales.orders";
        var slot = new GaussDbCdcSlot(server.connect(),"orders_slot","42",server.selectedTables);
        var envelope = io.github.rivomesh.cdc.Codec.encode(Map.of("TDDL","ALTER TABLE sales.orders RENAME TO moved_orders"));
        var ddl = new GaussDbSqlDecoding.DdlCommit("21",48,
                List.of(new GaussDbSqlDecoding.Frame("0/20","21",envelope)),false);
        assertTrue(slot.noSelectedRowsAtDdl(16,ddl,10));
        assertTrue(server.peekSql.contains("'decode-style','j'"));
        assertEquals("sales.moved_orders,sales.orders",server.companionScope);
        assertEquals(16,slot.confirmed());
        assertEquals(List.of("peek"),server.operations);
        assertEquals(false,slot.noSelectedRowsAtDdl(16,new GaussDbSqlDecoding.DdlCommit("22",48,ddl.frames(),false),10));
        assertEquals(16,slot.confirmed());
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
        assertEquals(evidence, FailureDiagnostics.context("SOURCE_CONNECT", failure.getMessage(), null, failure).sourceDiagnostics().get("gaussSlotPosition"));
    }

    @Test void coordinatorConsistentSnapshotAcceptsStaggeredPrimaryCsnsAndKeepsAheadProtection() throws Exception {
        var nodes = List.of("dn1", "dn2");
        var incremental = new GaussDbCnSlots("rm_orders_cn", 102L, nodes);
        var withSnapshot = new GaussDbCnSlots("rm_orders_cn", 102L, nodes, true);
        var caughtUp = coordinator(null, "102");
        assertEquals("GAUSSDB_CDC_START_SLOT_MISMATCH", assertThrows(IllegalStateException.class,
                () -> incremental.check(caughtUp, 102L, true, false)).getMessage());
        assertTrue(withSnapshot.check(caughtUp, 102L, true, false));
        assertTrue(withSnapshot.check(caughtUp, 110L, false, false));
        assertTrue(withSnapshot.inspectPrimaries(caughtUp, 102L).coversRequiredPosition());
        var ahead = coordinator(null, "103");
        assertThrows(GaussDbCnSlots.SlotAhead.class, () -> withSnapshot.check(ahead, 102L, true, false));
        assertFalse(withSnapshot.inspectPrimaries(ahead, 102L).coversRequiredPosition());
        assertFalse(withSnapshot.inspectPrimaries(coordinator(null, null), 102L).coversRequiredPosition());
    }

    @Test void distinguishesAMissingReplicationAccessRuleFromPasswordRejection() {
        var server = new io.github.rivomesh.gaussdb.jdbc.util.ServerErrorMessage(
                "SFATAL\0C28000\0MNo gs_hba.conf entry for replication connection from host \"192.0.2.17\", user \"sample\", SSL on.\0\0");
        var rejected = new io.github.rivomesh.gaussdb.jdbc.util.PSQLException(server);
        var classified = GaussDbCnSlots.classifyReplicationFailure(rejected);
        assertEquals("28000", classified.getSQLState());
        assertEquals(GaussDbCnSlots.REPLICATION_HBA_MISSING, classified.getMessage());
        assertEquals("hostssl replication capture_user 192.0.2.17/32 sha256",
                GaussDbCnSlots.replicationHbaExample("capture_user", classified.getCause()));
        assertEquals("host replication <capture-role> <worker-source-ip>/32 sha256",
                GaussDbCnSlots.replicationHbaExample("+all", null));
        assertEquals(GaussDbCnSlots.REPLICATION_HBA_MISSING,
                PipelineEngine.sourceErrorCode(classified, io.github.rivomesh.cdc.PipelineFailure.Phase.SOURCE_CONNECT, "GAUSSDB"));
        var passwordFailure = new SQLException("password authentication failed", "28P01");
        assertEquals(passwordFailure, GaussDbCnSlots.classifyReplicationFailure(passwordFailure));
    }

    @Test void distinguishesInternalDnAuthenticationFromOtherSourceReadErrors() {
        var server = new io.github.rivomesh.gaussdb.jdbc.util.ServerErrorMessage(
                "SFATAL\0C42809\0Mget_connect_to_dn: could not connect to port 30501: FATAL: dn_test_1: [FATAL] "
                        + "Connection from CN must use trust or gss auth method.\0\0");
        var failure = new io.github.rivomesh.gaussdb.jdbc.util.PSQLException(server);
        var phase = io.github.rivomesh.cdc.PipelineFailure.Phase.SOURCE_READ;
        var classified = GaussDbCnSlots.classifyDnReplicationFailure(failure);
        assertEquals("42809", classified.getSQLState());
        var code = PipelineEngine.sourceErrorCode(classified, phase, "GAUSSDB");
        assertEquals(GaussDbCnSlots.DN_REPLICATION_AUTH_REQUIRED, code);
        assertEquals(List.of("PRESERVE_SOURCE_LOGS", "REPAIR_CAPTURE_CAUSE", "RETRY_ORIGINAL_CHECKPOINT"),
                CaptureRecoveryReview.actions(code, phase.name(), "GAUSSDB", code));
        assertEquals(new GaussDbCnSlots.DnReplicationAccess("dn_test_1", 30501),
                FailureDiagnostics.context(phase.name(), code, null, classified).sourceDiagnostics().get("gaussDnReplicationAccess"));

        var unrelated = new io.github.rivomesh.gaussdb.jdbc.util.PSQLException(
                new io.github.rivomesh.gaussdb.jdbc.util.ServerErrorMessage("SERROR\0C42809\0MOther object error.\0\0"));
        assertEquals(unrelated, GaussDbCnSlots.classifyDnReplicationFailure(unrelated));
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

    @Test void liveInspectionAllowsActiveSlotsButStillRejectsAheadAndNeverRelaxesCapture() throws Exception {
        var slots = new GaussDbCnSlots("rm_orders_cn", 101L, List.of("dn1","dn2"), true);
        var active = coordinator(null,"105",null,true);
        slots.inspectLive(active,105L,false);
        assertThrows(GaussDbCnSlots.SlotAhead.class, () -> slots.inspectLive(active,104L,false));
        assertEquals("55P03",assertThrows(GaussDbCnSlots.DnBusy.class, () -> slots.check(active,105L,false,false)).getSQLState());
    }

    private static Connection coordinator(String cnCsn, String secondDnCsn, String deniedSqlState) {
        return coordinator(cnCsn,secondDnCsn,deniedSqlState,false);
    }

    @Test void workerWaitOnlyRetriesVerifiedBusyPrimariesAndReturnsFreshPositions() throws Exception {
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        var result = GaussDbCdcSource.awaitIdlePrimaries(()->{
            if (calls.incrementAndGet()<3) throw new GaussDbCnSlots.DnBusy();
            return java.util.Set.of(105L);
        },0,Long.MAX_VALUE);
        assertEquals(java.util.Set.of(105L),result);
        assertEquals(3,calls.get());
        assertThrows(GaussDbCnSlots.DnBusy.class,()->GaussDbCdcSource.awaitIdlePrimaries(()->{
            throw new GaussDbCnSlots.DnBusy();
        },0,0));
        var occupied = new java.sql.SQLTransientException("GAUSSDB_CDC_SLOT_IN_USE","55P03");
        assertEquals(occupied,assertThrows(SQLException.class,()->GaussDbCdcSource.awaitIdlePrimaries(()->{
            throw occupied;
        },0,Long.MAX_VALUE)));
    }

    @Test void deferredCaptureRequiresIdleCnAndVerifiedPrimarySet() throws Exception {
        var slots = new GaussDbCnSlots("rm_orders_cn",101L,List.of("dn1","dn2"),true);
        var busyCn = coordinator(null,"102",null,false,true,true);
        var error = assertThrows(SQLException.class,()->slots.checkedPositions(busyCn,105L,false,false));
        assertEquals("55P03",error.getSQLState());
        assertFalse(error instanceof GaussDbCnSlots.DnBusy);
        assertThrows(GaussDbCnSlots.SlotAhead.class,()->slots.checkedPositions(
                coordinator(null,"106",null,false,false,true),105L,false,false));
        var missing = assertThrows(IllegalStateException.class,()->slots.checkedPositions(
                coordinator(null,null,null,false,false,true),105L,false,false));
        assertEquals("GAUSSDB_CDC_CN_DN_SLOTS_UNVERIFIED",missing.getMessage());
        assertThrows(GaussDbCnSlots.DnBusy.class,()->slots.checkedPositions(
                coordinator(null,"102",null,false,false,true),105L,false,false));
        assertEquals(java.util.Set.of(101L,105L),slots.checkedPositions(
                coordinator(null,"105",null),105L,false,false));
    }

    private static Connection coordinator(String cnCsn, String secondDnCsn, String deniedSqlState, boolean active) {
        return coordinator(cnCsn,secondDnCsn,deniedSqlState,active,false,false);
    }

    private static Connection coordinator(String cnCsn, String secondDnCsn, String deniedSqlState, boolean active,
                                          boolean cnActive, boolean firstActive) {
        return proxy(Connection.class, (instance, method, args) -> switch (method.getName()) {
            case "prepareStatement" -> proxy(PreparedStatement.class, (statement, command, values) -> switch (command.getName()) {
                case "executeQuery" -> rows(new Object[] {cnCsn, cnActive});
                case "setString", "setQueryTimeout", "close" -> null;
                default -> throw new AssertionError(command);
            });
            case "createStatement" -> proxy(Statement.class, (statement, command, values) -> switch (command.getName()) {
                case "executeQuery" -> {
                    if (deniedSqlState != null) throw new SQLException("primary DN query failed",deniedSqlState);
                    Object[] first = {"dn1", "rm_orders_cn", "101", firstActive, "0/10"};
                    yield secondDnCsn == null ? rows(first)
                            : rows(first, new Object[] {"dn2", "rm_orders_cn", secondDnCsn, active, "0/11"});
                }
                case "setQueryTimeout", "close" -> null;
                default -> throw new AssertionError(command);
            });
            default -> throw new AssertionError(method);
        });
    }

    private static final class SlotServer {
        final List<String> operations = new ArrayList<>();
        final List<Integer> timeouts = new ArrayList<>();
        String confirmed = "0/10", csn;
        boolean disconnectOnAdvance, cancelPeek, cancelAdvance;
        boolean nonLocal, invalidEncoding;
        String selectedTables, inspectSql, peekSql, companionScope;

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
                case "setString", "setLong", "setInt" -> { parameters.put((int) args[0], args[1]); yield null; }
                case "setQueryTimeout" -> { timeouts.add((Integer) args[0]); yield null; }
                case "setFetchSize", "close" -> null;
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
                if (cancelPeek) throw new SQLException("fixture cancelled", "57014", 10490);
                if (sql.contains("'enable-ddl-decoding','false'")) {
                    assertEquals("0/30",parameters.get(2));
                    companionScope = (String) parameters.get(4);
                } else assertEquals(selectedTables, parameters.get(2));
                if (invalidEncoding) throw new SQLException("invalid UTF8 fixture", "22021");
                return "0/10".equals(confirmed)
                        ? rows(new Object[] {"0/12","21","BEGIN 21"}, new Object[] {"0/30","21","COMMIT 21 CSN 101"})
                        : rows();
            }
            if (sql.contains("pg_replication_slot_advance")) {
                operations.add("advance");
                if (cancelAdvance) throw new SQLException("fixture cancelled", "57014", 10490);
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
