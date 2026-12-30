package io.github.rivomesh;

import io.github.rivomesh.api.JdbcWorkspaceWriteProvider;
import io.github.rivomesh.gaussdb.jdbc.PGResultSetMetaData;

import java.sql.*;
import java.util.*;

/** Deliberately small PostgreSQL grammar. Unrecognized syntax stays read-only. */
public final class GaussDbGridOrigin extends PgGridOrigin {
    @Override public Descriptor descriptor() {
        return new Descriptor("GAUSSDB", "result.origin", 1, View.TABLE, Set.of(Action.QUERY), 500);
    }

    @Override boolean supports(PgGridType type) { return true; }

    @Override Base base(ResultSetMetaData metadata, int index) throws SQLException {
        if (!(metadata instanceof PGResultSetMetaData pg)) throw new SQLException("UNVERIFIED_RESULT");
        return new Base(pg.getBaseSchemaName(index),pg.getBaseTableName(index),pg.getBaseColumnName(index));
    }

    @Override JdbcWorkspaceWriteProvider.Identity verify(Connection connection, JdbcWorkspaceWriteProvider.Table table, java.util.Set<String> insertOnly)
            throws SQLException {
        return GaussDbGridWriter.identify(connection,table,null,new HashMap<>(),insertOnly);
    }
}
