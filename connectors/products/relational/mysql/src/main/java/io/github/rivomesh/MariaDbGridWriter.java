package io.github.rivomesh;

public final class MariaDbGridWriter extends MysqlGridWriter {
    @Override public String product() { return "MARIADB"; }
    @Override MysqlGrid grid() { return new MariaDbGrid(); }
    @Override MysqlRestrictedQuery connector() { return new MariaDbRestrictedQuery(); }
}
