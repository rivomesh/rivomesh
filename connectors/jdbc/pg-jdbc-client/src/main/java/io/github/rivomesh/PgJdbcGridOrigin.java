package io.github.rivomesh;

import org.postgresql.PGResultSetMetaData;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;

abstract class PgJdbcGridOrigin extends PgGridOrigin {
    @Override Base base(ResultSetMetaData metadata, int index) throws SQLException {
        if (!(metadata instanceof PGResultSetMetaData pg)) throw new SQLException("UNVERIFIED_RESULT");
        return new Base(pg.getBaseSchemaName(index),pg.getBaseTableName(index),pg.getBaseColumnName(index));
    }
}
