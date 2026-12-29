package io.github.rivomesh;

import java.sql.Connection;
import java.util.Set;

/** Percona Server 8.4 InnoDB only. Do not infer support from MySQL protocol compatibility. */
public final class PerconaWorkspace {
    private static final String PRODUCT = "PERCONA_SERVER";
    private static final String SERVER = "@@version_comment LIKE 'Percona Server%'";

    private PerconaWorkspace() {}

    public static final class Queries extends MysqlRestrictedQuery {
        @Override public String product() { return PRODUCT; }
        @Override public boolean connectionRolesOnly() { return true; }
        @Override String serverCheck() { return SERVER; }
        @Override public boolean secure(Connection db, StatementUse use, String database, String login,
                                        Select query, Set<TableScope> tables) { return false; }
    }

    public static final class Grid extends MysqlGrid {
        @Override String product() { return PRODUCT; }
        @Override String versionCheck() { return super.versionCheck() + " AND " + SERVER; }
    }

    public static final class Plan extends MysqlGridPlan {
        @Override String product() { return PRODUCT; }
    }

    public static final class Writer extends MysqlGridWriter {
        @Override public String product() { return PRODUCT; }
        @Override MysqlGrid grid() { return new Grid(); }
        @Override MysqlRestrictedQuery connector() { return new Queries(); }
    }
}
