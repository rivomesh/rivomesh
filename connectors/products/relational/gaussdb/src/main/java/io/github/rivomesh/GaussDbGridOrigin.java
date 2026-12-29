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

    @Override int additionalType(int oid) {
        return switch (oid) {
            case 21 -> Types.SMALLINT;
            case 1114 -> Types.TIMESTAMP;
            case 3969 -> Types.NVARCHAR;
            case 1009 -> Types.ARRAY;
            case 3802 -> Types.LONGVARCHAR;
            default -> Types.OTHER;
        };
    }

    @Override boolean matchesType(ResultSetMetaData meta,int index,int expected) throws SQLException {
        // The GaussDB driver can report a native JSONB column as OTHER.
        return switch(expected) {
            case Types.NVARCHAR -> "nvarchar2".equalsIgnoreCase(meta.getColumnTypeName(index));
            case Types.ARRAY -> "_text".equalsIgnoreCase(meta.getColumnTypeName(index))
                    || "text[]".equalsIgnoreCase(meta.getColumnTypeName(index));
            case Types.LONGVARCHAR -> "jsonb".equalsIgnoreCase(meta.getColumnTypeName(index));
            default -> super.matchesType(meta,index,expected);
        };
    }

    @Override Base base(ResultSetMetaData metadata, int index) throws SQLException {
        if (!(metadata instanceof PGResultSetMetaData pg)) throw new SQLException("UNVERIFIED_RESULT");
        return new Base(pg.getBaseSchemaName(index),pg.getBaseTableName(index),pg.getBaseColumnName(index));
    }

    @Override JdbcWorkspaceWriteProvider.Identity verify(Connection connection, JdbcWorkspaceWriteProvider.Table table, java.util.Set<String> insertOnly)
            throws SQLException {
        return GaussDbGridWriter.identify(connection,table,null,new HashMap<>(),insertOnly);
    }
}
