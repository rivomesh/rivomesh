package io.github.rivomesh;

import io.github.rivomesh.api.JdbcVendorProfile;
import io.github.rivomesh.cdc.TableSchema;
import org.junit.jupiter.api.Test;

import java.sql.Types;
import java.util.ServiceLoader;

import static org.junit.jupiter.api.Assertions.*;

class Db2TargetDialectTest {
    @Test void nativeWriterPreservesV1SqlAndReceiptNames() {
        var dialect = ServiceLoader.load(JdbcVendorProfile.class).stream()
                .map(ServiceLoader.Provider::get)
                .filter(profile -> profile.product().equals("IBM_DB2"))
                .findFirst().orElseThrow().sqlTarget();
        assertEquals("rm_sink_job", dialect.receiptTableName("job"));
        assertEquals("rm_sink_table", dialect.receiptTableName("table"));
        assertEquals("_rivomesh_owner", dialect.ownershipTable());
        assertEquals(" WITH RS USE AND KEEP UPDATE LOCKS", dialect.updateLock());
        assertEquals("CREATE TABLE \"COPY\".\"WITNESS\" (id BIGINT)",
                dialect.createSql("CREATE TABLE IF NOT EXISTS \"COPY\".\"WITNESS\" (id BIGINT)"));
        assertEquals("SELECT 1 FROM \"COPY\".\"WITNESS\" FETCH FIRST 1 ROWS ONLY",
                dialect.firstRowQuery("\"COPY\".\"WITNESS\""));

        var column = new TableSchema.Column();
        column.type = TableSchema.Type.STRING;
        column.length = 2000;
        assertEquals("VARCHAR(2000 CODEUNITS32)", dialect.columnType(column));
        assertEquals(Types.VARCHAR, dialect.nullJdbcType(column));
        column.length = 2001;
        assertEquals("CLOB(16M)", dialect.columnType(column));
        assertEquals(Types.CLOB, dialect.nullJdbcType(column));
        column.type = TableSchema.Type.TIME;
        assertEquals("VARCHAR(32)", dialect.columnType(column));
        assertTrue(dialect.bindAsText(column.type));
        column.type = TableSchema.Type.JSON;
        assertTrue(dialect.bindAsText(column.type));
        column.type = TableSchema.Type.DECIMAL;
        column.precision = 32;
        assertEquals("DB2_DECIMAL_RANGE_UNSUPPORTED",
                assertThrows(IllegalArgumentException.class, () -> dialect.columnType(column)).getMessage());
    }
}
