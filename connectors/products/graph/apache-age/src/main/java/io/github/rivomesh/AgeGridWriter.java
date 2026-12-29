package io.github.rivomesh;

import io.github.rivomesh.age.AgeRestrictedQuery;
import io.github.rivomesh.api.JdbcWorkspaceWriteProvider;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Set;

/** Ordinary PG16 heap relations only. Never treat a graph label as a row editor target. */
public final class AgeGridWriter extends PgWorkspaceWriter {
    private static final String PRODUCT = new AgeRestrictedQuery().product();

    public AgeGridWriter() {
        super(new AgeRestrictedQuery(), """
                AND pg_catalog.current_setting('server_version_num')::int / 10000 = 16
                AND n.nspname <> 'information_schema' AND pg_catalog.left(n.nspname,3) <> 'pg_'
                AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhrelid=c.oid)
                AND (%s)
                """.formatted(AgeRestrictedQuery.RELATIONAL_SCHEMA), null);
    }
    @Override public String product() { return PRODUCT; }

    public static final class Origin extends PgJdbcGridOrigin {
        private final AgeGridWriter writer = new AgeGridWriter();

        @Override public Descriptor descriptor() {
            return new Descriptor(PRODUCT,"result.origin",1,View.TABLE,Set.of(Action.QUERY),500);
        }
        @Override JdbcWorkspaceWriteProvider.Identity verify(Connection connection, JdbcWorkspaceWriteProvider.Table table,
                                                             Set<String> insertOnly) throws SQLException {
            return writer.gridIdentity(connection,table);
        }
    }

    public static final class Estimate extends PgJdbcGridOrigin.Estimate {
        @Override public Descriptor descriptor() {
            return new Descriptor(PRODUCT,"query.estimate",1,View.TABLE,Set.of(Action.QUERY),200);
        }
    }

    public static final class Planner extends PgGridPlan {
        @Override public Descriptor descriptor() {
            return new Descriptor(PRODUCT,"change.plan",1,View.TABLE,Set.of(Action.INSERT,Action.UPDATE,Action.DELETE),200);
        }
    }
}
