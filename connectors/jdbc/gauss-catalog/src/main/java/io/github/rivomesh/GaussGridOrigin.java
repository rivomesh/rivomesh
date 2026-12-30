package io.github.rivomesh;

import io.github.rivomesh.gaussdb.jdbc.PGResultSetMetaData;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;

/** Only driver-reported origins from the relocated Gauss driver are trusted. */
abstract class GaussGridOrigin extends PgGridOrigin {
    @Override final Base base(ResultSetMetaData metadata, int index) throws SQLException {
        if (!(metadata instanceof PGResultSetMetaData pg)) throw new SQLException("UNVERIFIED_RESULT");
        return new Base(pg.getBaseSchemaName(index),pg.getBaseTableName(index),pg.getBaseColumnName(index));
    }
}
