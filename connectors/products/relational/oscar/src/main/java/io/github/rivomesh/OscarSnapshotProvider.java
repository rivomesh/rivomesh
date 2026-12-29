package io.github.rivomesh;

import io.github.rivomesh.api.*;
import io.github.rivomesh.api.NativeSnapshotProvider.CatalogEvidence;
import java.util.List;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;

public final class OscarSnapshotProvider extends JdbcCatalogSnapshotProvider implements JdbcWorkspaceProvider, io.github.rivomesh.api.CaptureProvider {
    @Override public java.util.Map<String,Factory> captureFactories() {
        return JdbcOutboxSource.factories(this, Settings::new);
    }

    @Override public String product() { return "OSCAR"; }
    @Override public boolean statementCancelled(SQLException failure) {
        // Oscar JDBC16 also uses 40000 for other transaction rollbacks.
        return "40000".equals(failure.getSQLState()) && failure.getErrorCode() == 0
                && failure.getMessage() != null
                && failure.getMessage().strip().matches("ERROR,\\s*当前事务被强行终止,?");
    }

    @Override public String driver() { return "com.oscar.Driver"; }
    @Override protected String endpointPrefix() { return "jdbc:oscar://"; }

    @Override protected String tablesSql() {
        return """
                SELECT c.relname,c.oid,CASE WHEN c.relkind='r' THEN 1 ELSE 0 END
                FROM sys_class c JOIN sys_namespace n ON c.relnamespace=n.oid
                WHERE n.nspname=? AND c.relkind IN ('r','v') ORDER BY c.relname
                """;
    }

    @Override protected void check(Connection connection, String database) throws SQLException {
        if (!OscarDatabase.matches(connection))
            throw new IllegalStateException("OSCAR_SOURCE_DATABASE_CHANGED");
    }

    @Override protected Map<String,String> positionFields(Connection connection, Settings settings) throws SQLException {
        var db = OscarDatabase.primary(connection, "OSCAR_SOURCE_IDENTITY_UNAVAILABLE");
        return Map.of("database", db.name(), "system", db.identity(), "mode", "snapshot");
    }

    @Override public int spiVersion() { return ConnectorProtocol.SPI.version(); }
    @Override public boolean metadataMayOmitCatalog() { return true; }
    @Override public void validateTask(TaskScope.Source scope) {
        if (scope.targets().stream().anyMatch(t -> t == null || !("POSTGRESQL".equals(t.product()) || "OSCAR".equals(t.product()))
                || !t.providedJdbc() || t.reuseBusinessStructure()))
            throw new IllegalArgumentException("OSCAR_SOURCE_CONFIGURATION_INVALID");
    }

    @Override public ConnectionProfile jdbcConnectionProfile() {
        String example = "jdbc:oscar://oscar.example:2003/OSRDB";
        return new ConnectionProfile("Oscar", "https://shentongdata.com/", endpointPrefix(),
                example, example, null, CatalogProtocol.BOUND, false);
    }
    @Override public CatalogEvidence jdbcCatalogEvidence(ConnectorCapability.Role role) {
        var modes = List.of(ConnectorCapability.Mode.SNAPSHOT, ConnectorCapability.Mode.INCREMENTAL);
        var profiles = List.of(new ConnectorCapability.Profile("7.0.8 ARM64", "SINGLE", modes),
                new ConnectorCapability.Profile("8.0.251217 AMD64", "SINGLE", modes));
        return role == ConnectorCapability.Role.SOURCE
                ? new CatalogEvidence(ConnectorCapability.Status.VERIFIED,
                "Verified snapshot to PostgreSQL, resume and gap detection. Incremental sync requires one primary-key table and a transactional outbox. Unlogged writes are not captured.",
                "已验证全量到 PostgreSQL、断点续读和缺口停止。增量需选择一张有主键的表并在同一事务中维护变更表，未记录的写入不会同步。", profiles)
                : new CatalogEvidence(ConnectorCapability.Status.VERIFIED,
                "Fresh tables from MySQL or PostgreSQL. Verified snapshots, incremental delivery, replay, rollback and restart receipts.",
                "支持 MySQL 或 PostgreSQL 源端向新表投递。已验证全量、增量、重放、冲突回滚和重启回执。", profiles);
    }
    @Override public ConnectorCapability.Status sqlRoleStatus() { return ConnectorCapability.Status.VERIFIED; }
    @Override public BoundRead boundRead() { return new BoundRead(128, true, false); }
    @Override public String databaseListSql() { return null; }
    @Override public String currentDatabaseSql() { return "SELECT current_database()"; }

    @Override public CatalogDialect catalogDialect() {
        return new CatalogDialect() {
            @Override public String orderedName(String expression) { return expression; }
            @Override public boolean canPreview(String type) { return false; }
            @Override public String previewValue(String column, String type, int limit) { return "NULL"; }
            @Override public Map<String,String> observationProperties(int timeout) { return Map.of(); }
        };
    }

    @Override public CatalogQuery catalogQuery(ObjectKind kind, String schema, String table, boolean preview) {
        String tables = "sys_class c JOIN sys_namespace n ON c.relnamespace=n.oid";
        return switch (kind) {
            case SCHEMA -> new CatalogQuery("(SELECT DISTINCT n.nspname FROM " + tables + " WHERE c.relkind='r') ns",
                    "nspname", "NULL", "NULL", List.of(), List.of());
            case TABLE -> new CatalogQuery(tables, "c.relname", "'TABLE'", "NULL",
                    List.of("n.nspname=?", "c.relkind='r'"), List.of(schema));
            case COLUMN -> new CatalogQuery(tables + " JOIN sys_attribute a ON a.attrelid=c.oid JOIN sys_type t ON a.atttypid=t.oid",
                    "a.attname", "t.typname", "a.attnum", List.of("n.nspname=?", "c.relname=?",
                    "a.attnum>0", "NOT a.attisdropped"), List.of(schema, table));
        };
    }
}
