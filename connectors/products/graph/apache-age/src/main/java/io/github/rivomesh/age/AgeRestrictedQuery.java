package io.github.rivomesh.age;

import io.github.rivomesh.PgRestrictedQuery;

/** AGE graph relations stay outside the saved-login relational query surface. */
public final class AgeRestrictedQuery extends PgRestrictedQuery {
    public static final String RELATIONAL_SCHEMA = """
                n.nspname <> 'ag_catalog'
                AND EXISTS (SELECT 1 FROM pg_catalog.pg_extension WHERE extname='age' AND extversion='1.6.0')
                AND NOT EXISTS (SELECT 1 FROM ag_catalog.ag_graph g WHERE g.namespace = n.oid)
                """;

    public AgeRestrictedQuery() {
        super(16, RELATIONAL_SCHEMA);
    }
    @Override public String product() { return ApacheAgeSnapshotSource.TYPE; }
    @Override public boolean connectionRolesOnly() { return true; }
}
