package io.github.rivomesh;

import io.github.rivomesh.api.JdbcWorkspaceWriteProvider;

import java.sql.*;
import java.util.*;

/** Deliberately small PostgreSQL grammar. Unrecognized syntax stays read-only. */
public final class GaussDbGridOrigin extends GaussGridOrigin {
    @Override public Descriptor descriptor() {
        return new Descriptor("GAUSSDB", "result.origin", 1, View.TABLE, Set.of(Action.QUERY), 500);
    }

    @Override boolean supports(PgGridType type) { return true; }

    @Override JdbcWorkspaceWriteProvider.Identity verify(Connection connection, JdbcWorkspaceWriteProvider.Table table, java.util.Set<String> insertOnly)
            throws SQLException {
        return GaussDbGridWriter.identify(connection,table,null,new HashMap<>(),insertOnly);
    }
}
