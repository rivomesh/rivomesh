package io.github.rivomesh;

import java.sql.Connection;
import java.util.Set;

/** Require an 8.0 PolarDB kernel marker even when the endpoint speaks ordinary MySQL. */
public final class PolarDbWorkspace {
    private static final String PRODUCT = "POLARDB";
    private static final String VERSION = "VERSION() LIKE '8.0.%'";
    private static final String SERVER = "EXISTS (SELECT 1 FROM performance_schema.global_variables "
            + "WHERE LOWER(variable_name) LIKE '%polardb_version%' AND LENGTH(TRIM(variable_value)) > 0)";

    private PolarDbWorkspace() {}

    public static final class Queries extends MysqlRestrictedQuery {
        @Override public String product() { return PRODUCT; }
        @Override public boolean connectionRolesOnly() { return true; }
        @Override String versionCheck() { return VERSION; }
        @Override String serverCheck() { return SERVER; }
        @Override public boolean secure(Connection db, StatementUse use, String database, String login,
                                        Select query, Set<TableScope> tables) { return false; }
    }

    public static final class Grid extends MysqlGrid {
        @Override String product() { return PRODUCT; }
        @Override String versionCheck() { return VERSION+" AND "+SERVER+" AND @@global.read_only=0"; }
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
