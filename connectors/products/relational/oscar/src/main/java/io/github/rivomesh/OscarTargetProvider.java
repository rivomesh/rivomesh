package io.github.rivomesh;

import io.github.rivomesh.api.*;
import java.net.URI;
import java.sql.*;
import java.util.*;

public final class OscarTargetProvider extends CatalogJdbcTargetProvider implements io.github.rivomesh.api.ReplicationProfile.RowChangeTarget {
    private static final Dialect DIALECT = new Dialect();
    @Override public Profile profile() {
        return new Profile("OSCAR", "Oscar", "OSCAR_TRANSACTIONAL_V1", Engine.PROVIDER, null, List.of());
    }
    @Override public String engineId() { return "OSCAR_NATIVE_V1"; }
    @Override public String jdbcDriver() { return "com.oscar.Driver"; }
    @Override public String endpointExample() { return "jdbc:oscar://oscar.example:2003/OSRDB"; }
    @Override public JdbcTargetDialect dialect() { return DIALECT; }
    @Override public TaskProfile taskProfile() {
        return new TaskProfile(Set.of("MYSQL", "POSTGRESQL", "OSCAR"),
                Set.of(TaskScope.Mode.SNAPSHOT_ONLY, TaskScope.Mode.SNAPSHOT_AND_INCREMENTAL));
    }
    @Override public void validateOptions(Map<String,String> options) {
        if (!options.isEmpty()) throw new IllegalArgumentException("JDBC_TARGET_OPTION_INVALID");
    }
    @Override public void validateEndpoint(String endpoint) { destinationKey(endpoint); }
    @Override public String destinationKey(String endpoint) {
        if (endpoint == null || !endpoint.startsWith("jdbc:oscar://"))
            throw new IllegalArgumentException("TARGET_URL_INVALID");
        URI uri;
        try { uri = URI.create(endpoint.substring(5)); }
        catch (IllegalArgumentException e) { throw new IllegalArgumentException("TARGET_URL_INVALID"); }
        if (uri.getHost() == null || uri.getUserInfo() != null || uri.getFragment() != null || uri.getQuery() != null
                || uri.getPort() == 0 || uri.getPort() > 65535 || !uri.getRawPath().matches("/[A-Za-z0-9_]+"))
            throw new IllegalArgumentException("TARGET_URL_INVALID");
        return "jdbc:oscar://" + uri.getHost().toLowerCase(Locale.ROOT) + ":" +
                (uri.getPort() == -1 ? 2003 : uri.getPort()) + uri.getRawPath().toUpperCase(Locale.ROOT);
    }
    @Override public Database inspect(Connection db) throws SQLException {
        var identity = OscarDatabase.primary(db, "JDBC_TARGET_IDENTITY_UNAVAILABLE");
        return new Database(identity.name(), db.getMetaData().getDatabaseProductVersion(),
                identity.name() + "/" + identity.identity());
    }
    @Override public boolean provesSeparateSource(Connection db, String product) throws SQLException {
        return taskProfile().sourceProducts().contains(product) && DIALECT.matchesDatabase(db);
    }
    @Override protected String schemaCatalog() { return "(SELECT nspname AS schema_name FROM sys_namespace) ns"; }
    @Override protected String tableCatalogSql() {
        return "(SELECT n.nspname AS table_schema,c.relname AS table_name,'BASE TABLE' AS table_type "
                + "FROM sys_class c JOIN sys_namespace n ON c.relnamespace=n.oid WHERE c.relkind='r') objects";
    }
    private static final class Dialect extends CreateOnlyJdbcDialect {
        @Override public boolean possibleReceiptConflict(SQLException failure) {
            return "23000".equals(failure.getSQLState());
        }
        @Override public boolean matchesDatabase(Connection db) throws SQLException {
            return OscarDatabase.matches(db);
        }
        @Override public boolean checkBusinessDependencies(Connection db, JdbcTargetMaintenance.Relation table,
                                                           boolean approvedForeignKeys, String writerTrigger) throws SQLException {
            try (var query = db.prepareStatement("""
                    SELECT c.reltriggers, (SELECT COUNT(*) FROM sys_constraint k
                        WHERE k.contype='f' AND (k.conrelid=c.oid OR k.confrelid=c.oid))
                    FROM sys_class c JOIN sys_namespace n ON n.oid=c.relnamespace
                    WHERE n.nspname=? AND c.relname=? AND c.relkind='r'
                    """)) {
                query.setString(1,table.schema());
                query.setString(2,table.name());
                try (var rows = query.executeQuery()) {
                    if (!rows.next() || rows.getInt(1) != 0 || rows.wasNull())
                        throw new IllegalStateException("TARGET_TRIGGERS_REQUIRE_PLAN");
                    if (rows.getLong(2) != 0 || rows.wasNull() || rows.next())
                        throw new IllegalStateException("TARGET_FOREIGN_KEYS_REQUIRE_PLAN");
                }
            }
            return true;
        }
    }
}
