package io.github.rivomesh;

import io.github.rivomesh.api.JdbcAnalyticalProfile.PostgresMpp;
import io.github.rivomesh.api.JdbcWorkspaceWriteProvider.Identity;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider.Endpoint;
import java.sql.Connection;
import java.sql.SQLException;

/** Coordinator queries use the configured database. Exclude external, inherited and trigger-backed relations. */
public final class MppTableWorkspace {
    private MppTableWorkspace() {}

    public static JdbcTableWorkspace.Profile profile(PostgresMpp engine) {
        String catalog = """
                SELECT n.nspname AS ws_owner,c.relname AS ws_name,c.oid AS ws_id
                  FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                 WHERE c.relkind='r' AND NOT c.relhasrules AND NOT c.relhastriggers
                   AND n.nspname NOT LIKE 'pg!_%' ESCAPE '!'
                   AND pg_catalog.has_schema_privilege(n.oid,'USAGE')
                   AND pg_catalog.has_table_privilege(c.oid,'SELECT')
                   AND current_setting('gp_role')='dispatch' AND
                """ + engine.snapshotRelationFilter();
        return new JdbcTableWorkspace.Profile(engine.product(),"org.postgresql.Driver","jdbc:postgresql://",
                5432,null,"",false,JdbcTableWorkspace.Page.LIMIT,"SELECT pg_catalog.current_database()",catalog);
    }

    public abstract static class Writer extends JdbcTableWorkspace.Writer {
        private final PostgresMpp engine;
        protected Writer(PostgresMpp engine) {
            super(profile(engine));
            this.engine=engine;
        }
        @Override protected void begin(Connection db,Endpoint endpoint,Table table,Identity identity)throws SQLException {
            engine.requireWritableCoordinator(db);
            // Distributed primary keys include distribution columns. Never mutate the only key.
            db.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            db.setAutoCommit(false);
        }
    }
}
