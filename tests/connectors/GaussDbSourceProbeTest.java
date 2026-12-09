package io.github.rivomesh.platform;

import org.junit.jupiter.api.Test;

import java.sql.SQLException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

final class GaussDbSourceProbeTest {
    @Test void classifiesSlotsWithoutTreatingTheOtherFormatAsAnEmptyCatalog() {
        assertEquals("GAUSSDB_SLOT_PROBE_FOUND_CSN", GaussDbSlotProvision.gaussSlotProblem(false, "2910", null, null, false));
        assertEquals("GAUSSDB_SLOT_PROBE_FOUND_LSN", GaussDbSlotProvision.gaussSlotProblem(true, "0", "0/16", "0/10", false));
        assertEquals("GAUSSDB_SLOT_PROBE_ACTIVE", GaussDbSlotProvision.gaussSlotProblem(false, "0", "0/16", "0/10", true));
        assertEquals("GAUSSDB_SLOT_PROBE_POSITION_UNAVAILABLE", GaussDbSlotProvision.gaussSlotProblem(false, "0", "0/0", "0/10", false));
        assertNull(GaussDbSlotProvision.gaussSlotProblem(false, null, "0/16", "0/10", false));
        assertNull(GaussDbSlotProvision.gaussSlotProblem(true, null, null, null, false));
    }

    @Test void keepsPermissionUnsupportedCatalogAndTimeoutSeparate() {
        assertEquals("GAUSSDB_CDC_CN_DN_CHECK_DENIED", GaussDbSlotProvision.gaussSlotSqlIssue(new SQLException(null, "42501"), true));
        assertEquals("GAUSSDB_SLOT_PROBE_DN_UNSUPPORTED", GaussDbSlotProvision.gaussSlotSqlIssue(new SQLException(null, "0A000"), true));
        assertEquals("GAUSSDB_SLOT_PROBE_CATALOG_DENIED", GaussDbSlotProvision.gaussSlotSqlIssue(new SQLException(null, "42501"), false));
        assertEquals("GAUSSDB_SLOT_PROBE_CATALOG_UNSUPPORTED", GaussDbSlotProvision.gaussSlotSqlIssue(new SQLException(null, "42883"), false));
        assertEquals("GAUSSDB_SLOT_PROBE_TIMEOUT", GaussDbSlotProvision.gaussSlotSqlIssue(new SQLException(null, "57014"), false));
    }

    @Test void allowsSqlAsciiForDistributedCaptureAndPreservesTheOtherEncodingChecks() {
        assertNull(GaussDbSlotProvision.gaussCaptureIssue(false, true, true, true, "MYSQL", "SQL_ASCII", "logical"));
        assertEquals("GAUSSDB_SLOT_PROBE_UTF8_REQUIRED",
                GaussDbSlotProvision.gaussCaptureIssue(true, false, true, true, "B", "SQL_ASCII", "logical"));
        assertEquals("GAUSSDB_SLOT_PROBE_UTF8_REQUIRED",
                GaussDbSlotProvision.gaussCaptureIssue(false, true, true, true, "MYSQL", "GBK", "logical"));
        assertEquals("GAUSSDB_SLOT_PROBE_LOGICAL_WAL_REQUIRED",
                GaussDbSlotProvision.gaussCaptureIssue(false, true, true, true, "MYSQL", "SQL_ASCII", "replica"));
    }

    @Test void identifiesWhyTheSourceCannotProbeSlots() {
        assertEquals("GAUSSDB_SLOT_PROBE_CENTRALIZED_B_REQUIRED", GaussDbSlotProvision.gaussCaptureIssue(true, false, false, true, "PG", "UTF8", "logical"));
        assertEquals("GAUSSDB_SLOT_PROBE_LOGICAL_WAL_REQUIRED", GaussDbSlotProvision.gaussCaptureIssue(true, false, true, true, "B", "UTF8", "replica"));
        assertEquals("GAUSSDB_SLOT_PROBE_PRIMARY_REQUIRED", GaussDbSlotProvision.gaussCaptureIssue(false, true, true, false, "PG", "UTF8", "logical"));
        assertNull(GaussDbSlotProvision.gaussCaptureIssue(false, true, true, true, "PG", "UTF8", "logical"));
    }
}
