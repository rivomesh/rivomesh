package io.github.rivomesh;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class MysqlColumnTest {
    @Test void unsignedAndTemporalBinlogValuesPreserveTheirRangeAndPrecision() {
        MysqlColumn c = new MysqlColumn(); c.name = "n"; c.mysqlType = "bigint"; c.definition = "bigint unsigned"; c.type = io.github.rivomesh.cdc.TableSchema.Type.UINT64;
        assertEquals("18446744073709551615", c.fromBinlog(-1L));
        c.mysqlType = "datetime"; c.type = io.github.rivomesh.cdc.TableSchema.Type.DATETIME;
        assertEquals("2024-01-01 00:00:00.123456", c.fromBinlog(1704067200123456L));
        assertEquals("1969-12-31 23:59:59.999999", c.fromBinlog(-1L));
        assertNull(c.fromBinlog(null));
        assertThrows(IllegalArgumentException.class, () -> c.fromBinlog(Long.MIN_VALUE));
    }

}
