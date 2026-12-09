package io.github.rivomesh.cdc;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class DmMissingObjectTest {
    @Test void missingObjectDiagnosisUsesTheRealVendorRatherThanAllDataExceptions(){
        assertEquals("TARGET_TABLE_MISSING_REBUILD_REQUIRED",io.github.rivomesh.Sql.targetErrorCode(new dm.jdbc.driver.DMException("missing","22000",-2106,null)));
        assertEquals("TARGET_TABLE_MISSING_REBUILD_REQUIRED", io.github.rivomesh.Sql.targetErrorCode(
                new dm.jdbc.driver.DMException("subclass", "22000", -2106, null) {}));
        assertEquals("SQL_22000",io.github.rivomesh.Sql.targetErrorCode(new java.sql.SQLException("other vendor","22000",-2106)));
        assertEquals("SQL_22000",io.github.rivomesh.Sql.targetErrorCode(new dm.jdbc.driver.DMException("precision","22000",-6121,null)));
    }
}
