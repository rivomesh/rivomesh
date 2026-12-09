package io.github.rivomesh.platform;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class WorkspaceSelectLimitTest {
    @Test void insertsAtTheOuterBoundaryWithoutChangingCommentsOrNestedLimits() {
        assertCapped("POSTGRESQL", "WITH orders AS (SELECT id FROM sales LIMIT 4) SELECT id FROM orders; -- tail",
                "WITH orders AS (SELECT id FROM sales LIMIT 4) SELECT id FROM orders LIMIT 100; -- tail");
        assertCapped("GAUSSDB", "SELECT id FROM (SELECT id FROM orders LIMIT 20) q /* tail */",
                "SELECT id FROM (SELECT id FROM orders LIMIT 20) q LIMIT 100 /* tail */");
        assertCapped("POSTGRESQL", "SELECT $$LIMIT; UPDATE$$ AS note", "SELECT $$LIMIT; UPDATE$$ AS note LIMIT 100");
        assertCapped("MYSQL", "SELECT REPLACE('LIMIT', 'L', 'X') # tail", "SELECT REPLACE('LIMIT', 'L', 'X') LIMIT 100 # tail");
    }

    @Test void handlesNativeRowLimitSyntax() {
        assertCapped("ORACLE", "SELECT id FROM orders ORDER BY id;", "SELECT id FROM orders ORDER BY id FETCH FIRST 100 ROWS ONLY;");
        assertCapped("IBM_DB2", JdbcWorkspaces.require("IBM_DB2").prepareSql("SELECT ';' FROM orders; -- tail"),
                "SELECT ';' FROM orders FETCH FIRST 100 ROWS ONLY -- tail");
        assertEquals("SELECT 1; SELECT 2;", JdbcWorkspaces.require("IBM_DB2").prepareSql("SELECT 1; SELECT 2;"));
        assertCapped("SQLSERVER", "SELECT DISTINCT [Order ID] FROM #orders",
                "SELECT DISTINCT TOP (100) [Order ID] FROM #orders");
        assertCapped("GBASE_8S", "SELECT * FROM orders", "SELECT FIRST 100 * FROM orders");

    }

    @Test void leavesExplicitRowLimitsAndAmbiguousOrMutatingStatementsAlone() {
        for (String sql : List.of("SELECT id FROM sales LIMIT 120", "SELECT id FROM sales FETCH FIRST 3 ROWS ONLY",
                "SELECT id FROM sales FOR UPDATE", "SELECT id INTO other_sales FROM sales",
                "INSERT INTO sales SELECT 1", "UPDATE sales SET id=2 RETURNING id",
                "WITH removed AS (DELETE FROM sales RETURNING id) SELECT id FROM removed",
                "SELECT 1; DELETE FROM sales", "SELECT 1; SELECT 2", "SELECT 'unterminated")) unchanged("POSTGRESQL", sql);
        unchanged("GAUSSDB", "SELECT * FROM pg_catalog.pg_logical_slot_get_changes('slot', NULL, 200)");
        unchanged("GAUSSDB", "SELECT pg_replication_slot_advance('slot', '0/10')");
        assertCapped("GAUSSDB", "SELECT * FROM pg_logical_slot_peek_changes('slot', NULL, 200)",
                "SELECT * FROM pg_logical_slot_peek_changes('slot', NULL, 200) LIMIT 100");
        unchanged("MYSQL", "SELECT id FROM sales /*!50000 LIMIT 120 */");
        unchanged("SQLSERVER", "SELECT TOP(40) id FROM sales");
        unchanged("SQLSERVER", "SELECT id FROM sales UNION SELECT id FROM archive");
        unchanged("SQLSERVER", "SELECT id FROM sales FOR JSON PATH");
    }

    @Test void insertsBeforeDeclaredAnalyticalFormatAndSettings() {
        var profiles = io.github.rivomesh.cdc.CatalogSnapshots.catalogProducts().stream()
                .filter(product -> {
                    var syntax = io.github.rivomesh.cdc.CatalogSnapshots.workspaceSyntax(product);
                    return syntax != null && syntax.trailingResultFormat() != null && syntax.settingsClause() != null;
                }).toList();
        org.junit.jupiter.api.Assumptions.assumeFalse(profiles.isEmpty(), "Requires an installed analytical catalog module");
        for (String product : profiles) {
            var syntax = io.github.rivomesh.cdc.CatalogSnapshots.workspaceSyntax(product);
            String sql = "SELECT number FROM numbers(1000)", suffix = " " + syntax.settingsClause()
                    + " max_threads=1 FORMAT " + syntax.trailingResultFormat();
            assertCapped(product, "SELECT 1", "SELECT 1 LIMIT 100");
            assertCapped(product, sql + suffix, sql + " LIMIT 100" + suffix);
            unchanged(product, sql + " FORMAT UnsupportedFormat");
        }
    }

    private static void assertCapped(String product, String input, String expected) {
        var result = WorkspaceSelectLimit.prepare(input, product, 100);
        assertEquals(expected, result.sql());
        assertEquals(100, result.automaticLimit());
    }

    private static void unchanged(String product, String statement) {
        var result = WorkspaceSelectLimit.prepare(statement, product, 100);
        assertEquals(statement, result.sql());
        assertNull(result.automaticLimit());
    }

    @Test
    void nativeSnapshotAllowsOneBoundedSelectAgainstAnAllowedObject() {
        java.util.function.Predicate<String> index = name -> name.matches("[a-z][a-z0-9_-]{0,62}") && !name.startsWith("fixture-private-");
        var defaultLimit = WorkspaceSelectLimit.nativeSnapshotSelect("SELECT title FROM docs ORDER BY title;", 20, "SEARCH_FIXTURE", index);
        org.junit.jupiter.api.Assertions.assertEquals("SELECT title FROM docs ORDER BY title LIMIT 20", defaultLimit.sql());
        var oversized = WorkspaceSelectLimit.nativeSnapshotSelect("SELECT title FROM `orders-v1` LIMIT 999", 20, "SEARCH_FIXTURE", index);
        org.junit.jupiter.api.Assertions.assertEquals("SELECT title FROM `orders-v1` LIMIT 20", oversized.sql());
        for (String blocked : java.util.List.of("DELETE FROM docs", "SELECT title FROM docs; SELECT title FROM docs",
                "SELECT title FROM docs*", "SELECT title FROM `fixture-private-private`", "SELECT title FROM docs, others",
                "SELECT title FROM docs UNION SELECT title FROM others", "SELECT title FROM docs LIMIT 1 OFFSET 1")) {
            org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                    () -> WorkspaceSelectLimit.nativeSnapshotSelect(blocked, 20, "SEARCH_FIXTURE", index), blocked);
        }
    }
}
