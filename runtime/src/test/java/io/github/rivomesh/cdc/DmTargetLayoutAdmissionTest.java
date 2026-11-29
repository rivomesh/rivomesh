package io.github.rivomesh.cdc;

import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

final class DmTargetLayoutAdmissionTest {
    @Test
    void checksManagementAndEachMappedOwnerWithoutRequiringLegacyObjects() {
        var catalog = new Catalog();
        DmTargetLayoutAdmission.requireWriterLayout(catalog.connection(), "receipts", List.of("a", "b"));
        assertEquals(List.of("raw:receipts", "raw:a", "raw:b"), catalog.calls);
    }

    @Test
    void refusesPositivelyObservedCurrentReceiptBeforeCheckingBusinessScopes() {
        var catalog = new Catalog();
        catalog.rawOccupied = true;
        assertEquals("DM_TARGET_LAYOUT_REVIEW_REQUIRED", assertThrows(IllegalStateException.class,
                () -> DmTargetLayoutAdmission.requireWriterLayout(catalog.connection(), "receipts", List.of("business")))
                .getMessage());
        assertEquals(List.of("raw:receipts"), catalog.calls);
    }

    @Test
    void delegatedScopeKeepsLegacyWhenFilteredButRefusesWhenCurrentObjectIsVisible() {
        var catalog = new Catalog();
        catalog.rawFailure = new SQLException("insufficient privilege", "28000", -5504);
        DmTargetLayoutAdmission.requireWriterLayout(catalog.connection(), "receipts", List.of("delegated"));
        assertEquals(List.of("raw:receipts", "filtered:receipts", "raw:delegated", "filtered:delegated"), catalog.calls);

        catalog.calls.clear();
        catalog.filteredOccupied = true;
        assertEquals("DM_TARGET_LAYOUT_REVIEW_REQUIRED", assertThrows(IllegalStateException.class,
                () -> DmTargetLayoutAdmission.requireOwnershipLayout(catalog.connection(), "delegated")).getMessage());
        assertEquals(List.of("raw:delegated", "filtered:delegated"), catalog.calls);
    }

    @Test
    void propagatesUnexpectedRawAndFilteredFailuresAsCatalogUnavailable() {
        var catalog = new Catalog();
        var offline = new SQLException("connection lost", "08006", -7001);
        catalog.rawFailure = offline;
        assertCatalogFailure(catalog, offline, List.of("raw:business"));
        catalog.calls.clear();
        catalog.rawFailure = new SQLException("insufficient privilege", "28000", -5504);
        catalog.filteredFailure = offline;
        assertCatalogFailure(catalog, offline, List.of("raw:business", "filtered:business"));
    }

    private static void assertCatalogFailure(Catalog catalog, SQLException expected, List<String> calls) {
        var refused = assertThrows(IllegalStateException.class,
                () -> DmTargetLayoutAdmission.requireOwnershipLayout(catalog.connection(), "business"));
        assertEquals("DM_TARGET_LAYOUT_CATALOG_UNAVAILABLE", refused.getMessage());
        assertSame(expected, refused.getCause());
        assertEquals(calls, catalog.calls);
    }

    private static final class Catalog {
        private final List<String> calls = new ArrayList<>();
        private SQLException rawFailure, filteredFailure;
        private boolean rawOccupied, filteredOccupied;

        Connection connection() {
            return proxy(Connection.class, (connection, method, args) -> {
                assertEquals("prepareStatement", method.getName());
                String sql = (String) args[0];
                assertTrue(sql.startsWith("SELECT 1\n"));
                assertTrue(sql.contains(" AND obj.NAME IN ("));
                return statement(sql.contains("SYS.VSYSOBJECTS"));
            });
        }

        private PreparedStatement statement(boolean filtered) {
            return proxy(PreparedStatement.class, new InvocationHandler() {
                private String scope;
                private boolean returned;

                @Override
                public Object invoke(Object statement, java.lang.reflect.Method method, Object[] args) throws SQLException {
                    return switch (method.getName()) {
                        case "setString" -> {
                            if ((int) args[0] == 1) scope = (String) args[1];
                            yield null;
                        }
                        case "setQueryTimeout", "setMaxRows", "close" -> null;
                        case "executeQuery" -> {
                            calls.add((filtered ? "filtered:" : "raw:") + scope);
                            SQLException failure = filtered ? filteredFailure : rawFailure;
                            if (failure != null) throw failure;
                            yield proxy(ResultSet.class, (rows, resultMethod, argument) -> switch (resultMethod.getName()) {
                                case "next" -> {
                                    boolean occupied = (filtered ? filteredOccupied : rawOccupied) && !returned;
                                    returned = true;
                                    yield occupied;
                                }
                                case "close" -> null;
                                default -> throw new AssertionError(resultMethod.getName());
                            });
                        }
                        default -> throw new AssertionError(method.getName());
                    };
                }
            });
        }
    }

    private static <T> T proxy(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, handler));
    }
}
