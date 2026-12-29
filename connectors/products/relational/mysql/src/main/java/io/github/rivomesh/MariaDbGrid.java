package io.github.rivomesh;

public final class MariaDbGrid extends MysqlGrid {
    @Override String product() { return "MARIADB"; }
    @Override String serverIdentity() { return "@@server_uid"; }
    @Override String tablesView() { return "innodb_sys_tables"; }
    @Override String foreignView() { return "innodb_sys_foreign"; }
    @Override String versionCheck() { return "VERSION() LIKE '11.4.%' AND VERSION() LIKE '%MariaDB%'"; }
    @Override boolean signedLong(String type) { return "bigint(20)".equals(type); }
    @Override boolean noDefault(String value) { return value==null || "NULL".equals(value); }
}
