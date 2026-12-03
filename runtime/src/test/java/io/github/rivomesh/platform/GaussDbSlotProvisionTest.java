package io.github.rivomesh.platform;

import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

final class GaussDbSlotProvisionTest {
    private static final String SLOT = "rm_00112233445566778899aabbccddeeff";

    @Test void createsOnlyOneLsnSlotAndVerifiesItsConfirmedFlush() throws Exception {
        var db = new SlotDatabase(false);
        AtomicInteger authorized = new AtomicInteger();
        assertEquals(Map.of("slot", SLOT, "lsn", "EFF/3C1195A8"), provision(db, true, authorized));
        assertEquals(List.of(0), db.createOrders);
        assertEquals(1, authorized.get());
        assertEquals(Map.of("slot", SLOT, "lsn", "EFF/3C1195A8"), provision(db, true, authorized));
        assertEquals(List.of(0), db.createOrders);
        assertEquals(1, authorized.get());
    }

    @Test void coordinatorUsesItsPrimaryDnsRatherThanTheCreateReply() throws Exception {
        var db = new SlotDatabase(true);
        assertEquals(Map.of("slot", SLOT, "csn", "31100712"), provision(db, true, new AtomicInteger()));
        assertEquals(List.of(1), db.createOrders);
    }

    @Test void blocksPartialCoordinatorSlotsBeforeCreateAndDivergentCsnAfterward() throws Exception {
        var partial = new SlotDatabase(true);
        partial.partial = true;
        assertEquals("GAUSSDB_SLOT_CREATE_PARTIAL", provision(partial, true, new AtomicInteger()).get("issue"));
        assertTrue(partial.createOrders.isEmpty());

        var inconsistent = new SlotDatabase(true);
        inconsistent.dn2Csn = "31100713";
        assertEquals("GAUSSDB_SLOT_PROBE_CSN_MISMATCH", provision(inconsistent, true, new AtomicInteger()).get("issue"));
        assertEquals(List.of(1), inconsistent.createOrders);
        assertEquals("GAUSSDB_SLOT_PROBE_CSN_MISMATCH", provision(inconsistent, true, new AtomicInteger()).get("issue"));
        assertEquals(List.of(1), inconsistent.createOrders);
    }

    @Test void sharesTheAttemptNameAndReportsTheRealPermissionRejection() throws Exception {
        var db = new SlotDatabase(false);
        var unauthorized = provision(db, false, new AtomicInteger());
        assertEquals(Map.of("slot", SLOT, "issue", "GAUSSDB_SLOT_CREATE_PERMISSION_DENIED"), unauthorized);
        assertTrue(db.createOrders.isEmpty());

        db.createFailure = new SQLException("permission denied", "42501");
        assertEquals(unauthorized, provision(db, null, new AtomicInteger()));
        assertEquals(List.of(0), db.createOrders);
        assertThrows(IllegalArgumentException.class, () -> GaussDbSlotProvision.slotName("ui_unsafe';"));
    }

    @Test void stopsWhenAnEligibleSlotAlreadyExistsOrTheSelectedScopeChanged() throws Exception {
        var db = new SlotDatabase(false);
        db.otherEligibleSlot = true;
        assertEquals("GAUSSDB_SLOT_CREATE_CANDIDATE_AVAILABLE", provision(db, true, new AtomicInteger()).get("issue"));
        assertTrue(db.createOrders.isEmpty());
        assertEquals("GAUSSDB_SLOT_CREATE_SOURCE_CHANGED", GaussDbSlotProvision.provision(db.connection(), "other",
                "CENTRALIZED", "INCREMENTAL", SLOT, () -> Map.of("database", "app", "topology", "CENTRALIZED"),
                () -> fail("a changed source was authorized")).get("issue"));
    }

    private static Map<String, Object> provision(SlotDatabase db, Boolean permission, AtomicInteger guard) throws Exception {
        return GaussDbSlotProvision.provision(db.connection(), "app", db.coordinator ? "DISTRIBUTED" : "CENTRALIZED",
                "FULL_AND_INCREMENTAL", GaussDbSlotProvision.slotName("ui_00112233445566778899aabbccddeeff"), () -> {
                    var observation = new java.util.LinkedHashMap<String,Object>(Map.of("database", "app",
                            "topology", db.coordinator ? "DISTRIBUTED" : "CENTRALIZED", "fullAndIncremental", true));
                    if (permission != null) observation.put("slotCreatePermission", permission);
                    return observation;
                }, guard::incrementAndGet);
    }

    private static final class SlotDatabase {
        final boolean coordinator;
        final List<Integer> createOrders = new ArrayList<>();
        boolean created, partial, otherEligibleSlot;
        String dn2Csn = "31100712";
        SQLException createFailure;

        SlotDatabase(boolean coordinator) { this.coordinator = coordinator; }

        Connection connection() {
            return stub(Connection.class, (method, args) -> switch (method) {
                case "createStatement" -> stub(Statement.class, (query, values) -> switch (query) {
                    case "setQueryTimeout", "close" -> null;
                    case "executeQuery" -> inspect((String) values[0]);
                    default -> throw new AssertionError(query);
                });
                case "prepareStatement" -> prepared((String) args[0]);
                default -> throw new AssertionError(method);
            });
        }

        private PreparedStatement prepared(String sql) {
            var order = new AtomicInteger(-1);
            return stub(PreparedStatement.class, (method, args) -> switch (method) {
                case "setQueryTimeout", "setLong", "close" -> null;
                case "setString" -> { assertEquals(SLOT, args[1]); yield null; }
                case "setInt" -> { order.set((int) args[1]); yield null; }
                case "executeQuery" -> {
                    if (sql.contains("pg_try_advisory_lock")) yield rows(new Object[] {true});
                    assertTrue(sql.contains("pg_create_logical_replication_slot"));
                    createOrders.add(order.get());
                    if (createFailure != null) throw createFailure;
                    created = true;
                    yield rows(new Object[] {SLOT, "EFF/3C1195A8"});
                }
                default -> throw new AssertionError(method);
            });
        }

        private ResultSet inspect(String sql) {
            if (sql.startsWith("SELECT node_name::text"))
                return rows(new Object[] {"dn1"}, new Object[] {"dn2"});
            if (sql.startsWith("EXECUTE DIRECT")) {
                if (sql.contains("count(*)"))
                    return rows(new Object[] {"dn1", partial ? 1L : 0L}, new Object[] {"dn2", 0L});
                return rows(new Object[] {"dn1", SLOT, "31100712", false, "0/11"},
                        new Object[] {"dn2", SLOT, dn2Csn, false, "0/12"});
            }
            assertTrue(sql.contains("pg_get_replication_slots"), sql);
            if (created) return rows(new Object[] {SLOT, null, coordinator ? null : "EFF/3C1195A8",
                    coordinator ? null : "EFF/3C11958", false});
            if (otherEligibleSlot && !sql.contains("AND slot_name="))
                return rows(new Object[] {"dedicated", "0", "0/200", "0/100", false});
            return rows();
        }
    }

    private static ResultSet rows(Object[]... data) {
        int[] index = {-1};
        boolean[] nullValue = {false};
        return stub(ResultSet.class, (method, args) -> switch (method) {
            case "next" -> ++index[0] < data.length;
            case "close" -> null;
            case "wasNull" -> nullValue[0];
            case "getString", "getBoolean", "getLong" -> {
                Object value = data[index[0]][(int) args[0] - 1];
                nullValue[0] = value == null;
                yield switch (method) {
                    case "getBoolean" -> Boolean.TRUE.equals(value);
                    case "getLong" -> value == null ? 0L : (long) value;
                    default -> value;
                };
            }
            default -> throw new AssertionError(method);
        });
    }

    @FunctionalInterface
    interface Method { Object invoke(String method, Object[] args) throws SQLException; }

    private static <T> T stub(Class<T> type, Method behavior) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type},
                (proxy, method, args) -> behavior.invoke(method.getName(), args)));
    }
}
