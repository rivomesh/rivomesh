package io.github.rivomesh;

public final class MariaDbGridPlan extends MysqlGridPlan {
    @Override String product() { return "MARIADB"; }
}
