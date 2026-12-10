package io.github.rivomesh.api;

import java.util.Set;

/** Database selection and catalog visibility for OLAP frontends using the MySQL JDBC protocol. */
public interface MysqlProtocolOlapWorkspace extends JdbcWorkspaceProvider {
    @Override default String driver() { return "com.mysql.cj.jdbc.Driver"; }
    @Override default String databaseListSql() { return "SHOW DATABASES"; }
    @Override default String currentDatabaseSql() { return "SELECT DATABASE()"; }
    @Override default DatabaseSelection databaseSelection() { return JdbcDatabasePath::select; }

    @Override default boolean visibleCatalog(String name) {
        return !Set.of("information_schema", "mysql", "__internal_schema").contains(name);
    }
}
