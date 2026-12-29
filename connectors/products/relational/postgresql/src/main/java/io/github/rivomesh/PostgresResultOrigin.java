package io.github.rivomesh;

import io.github.rivomesh.api.JdbcWorkspaceWriteProvider;

import java.sql.*;
import java.util.*;

/** Deliberately small PostgreSQL grammar. Unrecognized syntax stays read-only. */
public final class PostgresResultOrigin extends PgJdbcGridOrigin {
    private final PostgresWorkspaceWriteProvider writer = new PostgresWorkspaceWriteProvider();

    @Override public Descriptor descriptor() {
        return new Descriptor("POSTGRESQL", "result.origin", 1, View.TABLE, Set.of(Action.QUERY), 500);
    }

    @Override JdbcWorkspaceWriteProvider.Identity verify(Connection connection, JdbcWorkspaceWriteProvider.Table table, java.util.Set<String> insertOnly)
            throws SQLException {
        return writer.gridIdentity(connection,table);
    }

    public static final class PlanEstimate extends PgJdbcGridOrigin.Estimate {
        @Override public Descriptor descriptor() {
            return new Descriptor(PostgresqlTargetProvider.PRODUCT,"query.estimate",1,View.TABLE,Set.of(Action.QUERY),200);
        }

    }
}
