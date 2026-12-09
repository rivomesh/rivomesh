package io.github.rivomesh.api;

/** Stable on-disk names and columns of the shared JDBC business-table ownership registry. */
public final class JdbcOwnershipLayout {
    public static final String LEGACY_TABLE = "_rivomesh_owner_v3";
    public static final String CURRENT_TABLE = "_rivomesh_owner";
    public static final String COLUMNS = " (table_name VARCHAR(128) NOT NULL PRIMARY KEY,"
            + "pipeline_id VARCHAR(128) NOT NULL,subscription_id VARCHAR(128) NOT NULL,generation VARCHAR(128) NOT NULL)";

    private JdbcOwnershipLayout() {}
}
