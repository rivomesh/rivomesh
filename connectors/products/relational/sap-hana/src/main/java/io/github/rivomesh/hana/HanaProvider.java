package io.github.rivomesh.hana;

import io.github.rivomesh.JdbcOutboxSource;
import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.ConnectorCapability;
import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.DatabaseSourceProvider;
import io.github.rivomesh.api.JdbcWorkspaceProvider;
import io.github.rivomesh.api.NativeSnapshotProvider.CatalogEvidence;
import io.github.rivomesh.api.NativeSnapshotProvider.JdbcAccess;
import io.github.rivomesh.api.TaskScope;
import io.github.rivomesh.cdc.SourceAdapter;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

public final class HanaProvider implements DatabaseSourceProvider.Configured<HanaProvider.Settings>, JdbcWorkspaceProvider, io.github.rivomesh.api.CaptureProvider {
    @Override public java.util.Map<String,Factory> captureFactories() {
        return JdbcOutboxSource.factories(this, Settings::new);
    }

    @Override public final boolean transactionalOutbox() { return true; }

    static final String PRODUCT = "SAP_HANA";
    static final String DRIVER = "com.sap.db.jdbc.Driver";
    static final String BUSINESS_TABLE = "IS_SYSTEM_TABLE='FALSE' AND IS_TEMPORARY='FALSE' AND IS_USER_DEFINED_TYPE='FALSE'"
            + " AND TABLE_TYPE IN ('ROW', 'COLUMN')";
    static final String DATABASE_SQL = "SELECT DATABASE_NAME FROM SYS.M_DATABASE";
    private static final String PREFIX = "jdbc:sap://";

    public record Settings(NativeSettings source, String database) implements io.github.rivomesh.api.CaptureProvider.DatabaseSelection {}

    @Override public boolean requiresOpenedJdbcIdentity() { return true; }
    @Override public String product() { return PRODUCT; }
    @Override public String driver() { return DRIVER; }
    @Override public Class<Settings> settingsType() { return Settings.class; }
    @Override public int spiVersion() { return ConnectorProtocol.SPI.version(); }

    @Override public Settings settings(NativeSettings source, String database, JsonNode options) {
        return new Settings(source, database);
    }

    @Override public String validate(Settings settings, int maximumRows) {
        var source = settings.source();
        if (source.endpoint() == null || settings.database() == null || settings.database().isBlank()
                || source.username() == null || source.username().isBlank()
                || source.clusterId() == null || !source.clusterId().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                || !source.singlePrimary())
            throw new IllegalArgumentException(PRODUCT + "_SOURCE_CONFIGURATION_INVALID");
        if (!source.endpoint().startsWith(PREFIX)) throw new IllegalArgumentException("TARGET_URL_INVALID");
        JdbcOutboxSource.validate(source);
        return null;
    }

    @Override public void validateTask(TaskScope.Source scope) {
        if (scope.targets().stream().anyMatch(target -> target == null || !target.providedJdbc() || target.reuseBusinessStructure()))
            throw new IllegalArgumentException(PRODUCT + "_SOURCE_POSTGRESQL_SNAPSHOT_REQUIRED");
    }

    @Override public SourceAdapter open(Settings settings, DatabaseSourceProvider.Context context) throws Exception {
        var catalog = new HanaSnapshotSource(settings, context.jdbc());
        return JdbcOutboxSource.bind(settings.source(), context.maximumRows(), catalog, catalog::begin, null);
    }

    @Override public Connection openInspection(Settings settings, JdbcAccess jdbc) throws SQLException {
        var source = settings.source();
        return jdbc.open(DRIVER, source.endpoint(), source.username(), source.credential(), Map.of());
    }

    @Override public boolean metadataMayOmitCatalog() { return true; }

    @Override public Set<String> publicDiagnosticCodes() {
        return Set.of(PRODUCT + "_SOURCE_CONFIGURATION_INVALID", PRODUCT + "_SOURCE_SNAPSHOT_ONLY",
                PRODUCT + "_SOURCE_POSTGRESQL_SNAPSHOT_REQUIRED", PRODUCT + "_SOURCE_IDENTITY_UNAVAILABLE",
                PRODUCT + "_SOURCE_DATABASE_CHANGED", PRODUCT + "_SOURCE_IDENTITY_CHANGED",
                PRODUCT + "_SOURCE_POSITION_CHANGED", PRODUCT + "_SOURCE_TABLE_PROFILE_UNSUPPORTED",
                PRODUCT + "_SOURCE_TABLE_SCOPE_UNAVAILABLE", PRODUCT + "_SOURCE_COLUMN_TYPE_UNSUPPORTED",
                PRODUCT + "_SOURCE_TIMESTAMP_PRECISION_UNSUPPORTED");
    }

    @Override public ConnectionProfile jdbcConnectionProfile() {
        return new ConnectionProfile("SAP HANA", "https://www.sap.com/products/data-cloud/hana.html", PREFIX,
                "jdbc:sap://hana.example:30015/?encrypt=true", "jdbc:sap://hana.example:30015", null, CatalogProtocol.BOUND, false);
    }

    @Override public CatalogEvidence jdbcCatalogEvidence(ConnectorCapability.Role role) {
        var profiles = List.of(new ConnectorCapability.Profile("2.00.089.06", "HXE_SINGLE_TENANT",
                List.of(ConnectorCapability.Mode.SNAPSHOT, ConnectorCapability.Mode.INCREMENTAL)));
        return role == ConnectorCapability.Role.SOURCE
                ? new CatalogEvidence(ConnectorCapability.Status.VERIFIED,
                "HANA Express 2.00.089.06 verified with ngdbc 2.25.9. Full loads to PostgreSQL or a distinct HANA tenant, restart and gap detection. Incremental capture requires a transactional outbox on one primary-key table. Unlogged changes are invisible.",
                "HANA Express 2.00.089.06 与 ngdbc 2.25.9 已验证全量到 PostgreSQL 或另一 HANA 租户、断点恢复和缺口停止。增量限一张主键表，业务事务须同步维护变更表。未记录的写入不会同步。", profiles)
                : new CatalogEvidence(ConnectorCapability.Status.VERIFIED,
                "MySQL, PostgreSQL or a distinct HANA tenant to fresh tables. HANA Express 2.00.089.06 verified snapshots, incremental delivery, replay, rollback and restart receipts.",
                "支持 MySQL、PostgreSQL 或不同 HANA 租户写入新表。HANA Express 2.00.089.06 已验证全量、增量、重放、冲突回滚和重启回执。", profiles);
    }

    @Override public ConnectorCapability.Status sqlRoleStatus() { return ConnectorCapability.Status.VERIFIED; }
    @Override public String databaseListSql() { return null; }
    @Override public String currentDatabaseSql() { return DATABASE_SQL; }

    @Override public String inspect(Connection connection) throws SQLException { return verify(connection); }

    static String verify(Connection connection) throws SQLException {
        var metadata = connection.getMetaData();
        String engine = metadata.getDatabaseProductName();
        if (engine == null || !("HDB".equalsIgnoreCase(engine) || engine.toLowerCase(Locale.ROOT).contains("hana")))
            throw new IllegalStateException("CONNECTION_PROFILE_MISMATCH");
        return metadata.getDatabaseProductVersion();
    }

    @Override public CatalogDialect catalogDialect() {
        return new CatalogDialect() {
            @Override public String orderedName(String expression) { return expression; }
            @Override public boolean canPreview(String relationType) { return false; }
            @Override public String previewValue(String quotedColumn, String nativeType, int characterLimit) { return "NULL"; }
            @Override public Map<String, String> observationProperties(int timeoutMillis) {
                String value = Integer.toString(timeoutMillis);
                return Map.of("connectTimeout", value, "communicationTimeout", value);
            }
        };
    }

    @Override public CatalogQuery catalogQuery(ObjectKind kind, String schema, String table, boolean preview) {
        return switch (kind) {
            case SCHEMA -> new CatalogQuery("(SELECT DISTINCT SCHEMA_NAME FROM SYS.TABLES WHERE " + BUSINESS_TABLE + ") AS APP_SCHEMAS",
                    "SCHEMA_NAME", "NULL", "NULL", List.of(), List.of());
            case TABLE -> new CatalogQuery("SYS.TABLES", "TABLE_NAME", "'TABLE'", "NULL",
                    List.of("SCHEMA_NAME = ?", BUSINESS_TABLE), List.of(schema));
            case COLUMN -> new CatalogQuery("SYS.TABLE_COLUMNS", "COLUMN_NAME", "DATA_TYPE_NAME", "POSITION",
                    List.of("SCHEMA_NAME = ?", "TABLE_NAME = ?"), List.of(schema, table));
        };
    }
}
