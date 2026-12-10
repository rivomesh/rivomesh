package io.github.rivomesh.cdc;

import com.mysql.cj.jdbc.exceptions.MySQLStatementCancelledException;
import io.github.rivomesh.api.JdbcConnectionReview;
import io.github.rivomesh.api.JdbcSourceRoleReview.Check;
import io.github.rivomesh.api.JdbcSourceRoleReview.Reader;
import io.github.rivomesh.api.JdbcSourceRoleReview.Status;
import io.github.rivomesh.api.JdbcWorkspaceProvider.CatalogDialect;
import io.github.rivomesh.api.JdbcWorkspaceProvider.EditorDialect;
import io.github.rivomesh.api.JdbcWorkspaceProvider.RoleSql;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Set;

public final class MysqlConnectionReview implements JdbcConnectionReview {
    private static final String IDENTITY = "CONNECTION_PRODUCT_PROFILE";
    private static final String REVIEW = "REVIEW_CONNECTION_PRODUCT";
    private static final MysqlTargetCatalog BROWSE = new MysqlTargetCatalog();
    private static final RoleSql CATALOG = new RoleSql("SELECT DATABASE()",
            "SELECT 1 FROM information_schema.SCHEMATA LIMIT 1",
            "SELECT 1 FROM information_schema.SCHEMATA WHERE CAST(SCHEMA_NAME AS BINARY) = CAST(? AS BINARY) LIMIT 1", false);

    @Override public boolean supports(String product) { return MysqlWireProfiles.mysqlWire(product); }

    @Override public CatalogDialect multiCatalogDialect() { return BROWSE.catalogDialect(); }

    @Override public void verifyCatalog(Connection connection, String product) throws SQLException {
        if (MysqlWireProfiles.legacy(product)) MysqlWireProfiles.require(product).openWriter(connection);
    }

    @Override public String catalogReadOnlyTransaction(Connection connection, String product) throws SQLException {
        return BROWSE.catalogReadOnlyTransaction(connection, product);
    }

    @Override public String catalogQuote(String name) { return BROWSE.quoteOwnedIdentifier(name); }

    @Override public List<String> catalogPreviewFilters(String product) {
        return MysqlWireProfiles.legacy(product) ? MysqlWireProfiles.require(product).previewColumnFilters()
                : BROWSE.previewColumnFilters();
    }

    @Override public boolean canPreviewCatalogTable(String product, String relationType) {
        return !MysqlWireProfiles.legacy(product) || "BASE TABLE".equals(relationType);
    }

    @Override public boolean requiresPreviewableColumn(String product) { return MysqlWireProfiles.legacy(product); }

    @Override public String catalogFailure(String product, SQLException failure) {
        var wire = MysqlWireProfiles.find(product);
        return wire == null ? null : wire.browseFailure(failure);
    }

    @Override public boolean catalogTimedOut(SQLException failure) { return failure.getErrorCode() == 3024; }

    @Override public boolean catalogAccessDenied(SQLException failure) {
        return switch (failure.getErrorCode()) {
            case 1044, 1142, 1143 -> true;
            default -> false;
        };
    }

    @Override public String legacySourceUrlGroup(String product) {
        return MysqlVariantProfile.known(product) || MysqlWireProfiles.legacy(product) ? "jdbc" : null;
    }

    @Override public String workspaceDatabasesSql() { return "SHOW DATABASES"; }
    @Override public EditorDialect editorDialect() { return EditorDialect.MYSQL; }

    @Override public boolean workspaceStatementCancelled(SQLException failure) {
        return failure instanceof MySQLStatementCancelledException
                || (failure.getErrorCode() == 1317 && "70100".equals(failure.getSQLState()));
    }

    @Override public boolean visibleWorkspaceDatabase(String name) {
        return !Set.of("information_schema", "performance_schema", "mysql", "sys").contains(name);
    }

    @Override public boolean matchesWorkspaceDriver(String driver) {
        return "com.mysql.cj.jdbc.Driver".equals(driver);
    }

    @Override public Map<String, String> workspaceConnectionDefaults() {
        return Map.of("connectTimeout", "5000", "socketTimeout", "12000");
    }

    @Override public void requireWorkspace(String product) {
        if (MysqlWireProfiles.legacy(product)) MysqlWireProfiles.require(product);
    }

    @Override public void openWorkspace(Connection connection, String product) throws SQLException {
        if (MysqlVariantProfile.known(product)) MysqlVariantProfile.verify(connection, product);
        if (MysqlWireProfiles.legacy(product)) MysqlWireProfiles.require(product).openWriter(connection);
    }

    @Override public String workspaceMismatch(String product, RuntimeException failure) {
        var profile = MysqlWireProfiles.find(product);
        if (profile == null || !(failure instanceof IllegalArgumentException)) return null;
        String rejected = profile.identityEvidence().rejected();
        return rejected.equals(failure.getMessage()) ? rejected : null;
    }

    @Override public boolean matchesCatalogPrefix(String prefix) { return "jdbc:mysql://".equals(prefix); }

    @Override public boolean verifiesEndpoint(String product) {
        return MysqlVariantProfile.known(product) || MysqlWireProfiles.legacy(product);
    }

    @Override public String inspect(Connection connection, String product, Purpose purpose) throws SQLException {
        var variant = MysqlVariantProfile.rules(product);
        if (variant == null) return MysqlWireProfiles.require(product).observe(connection).get("version");
        String observed = MysqlVariantProfile.verify(connection, product);
        return purpose == Purpose.PROBE || variant.reportIdentity() ? observed : null;
    }

    @Override public boolean fixedRoleProbe(String product) {
        var variant = MysqlVariantProfile.rules(product);
        return MysqlWireProfiles.legacy(product) || variant != null && variant.fixedRoleProbe();
    }

    @Override public boolean journalReadiness(String product) {
        var variant = MysqlVariantProfile.rules(product);
        return MysqlWireProfiles.legacy(product) || variant != null && variant.journalReadiness();
    }

    @Override public boolean snapshotOnly(String product) {
        return MysqlWireProfiles.legacy(product)
                || MysqlVariantProfile.known(product) && !MysqlVariantProfile.supportsChangeCapture(product);
    }

    @Override public String readinessSource(String product) {
        return MysqlVariantProfile.supportsChangeCapture(product) ? "MYSQL" : product;
    }

    @Override public RoleSql roleSql() { return CATALOG; }

    @Override public Check missingDatabase(String expected) {
        return expected == null
                ? new Check("CONNECTION_DATABASE", Status.NOT_CHECKED, "MYSQL_DEFAULT_DATABASE_NOT_SELECTED",
                        "SELECT_DATABASE_IF_REQUIRED")
                : new Check("CONNECTION_DATABASE", Status.FAILED, "DATABASE_MISMATCHED", "REVIEW_CONNECTION_DATABASE");
    }

    @Override public Check identity(String product, String version) {
        var variant = MysqlVariantProfile.rules(product);
        if (variant != null && variant.reportIdentity()) {
            var details = version == null || version.isBlank() ? Map.<String, String>of() : Map.of("serverVersion", version);
            return new Check(IDENTITY, Status.VERIFIED, product + "_ENGINE_OBSERVED", null)
                    .withVerification(details, variant.versionSql());
        }
        if (!MysqlWireProfiles.legacy(product)) return null;
        var nativeEvidence = MysqlWireProfiles.require(product).identityEvidence();
        return new Check(IDENTITY, Status.VERIFIED, nativeEvidence.observed(), null)
                .withVerification(Map.of("serverVersion", version), nativeEvidence.sql());
    }

    @Override public Check mismatch(String product) {
        var details = Map.of("expectedProduct", product);
        var variant = MysqlVariantProfile.rules(product);
        if (variant != null) return new Check(IDENTITY, Status.FAILED, "CONNECTION_PROFILE_MISMATCH", REVIEW)
                .withVerification(details, variant.reportIdentity() ? variant.versionSql() : "SELECT VERSION()");
        var nativeProfile = MysqlWireProfiles.find(product);
        if (nativeProfile == null) return null;
        var evidence = nativeProfile.identityEvidence();
        return new Check(IDENTITY, Status.FAILED, evidence.rejected(), REVIEW).withVerification(details, evidence.sql());
    }

    @Override public Check destination(String product, Reader reader) {
        var variant = MysqlVariantProfile.rules(product);
        if (variant == null || variant.primarySql() == null) return null;
        var primary = reader.one(variant.primarySql(), row -> {
            boolean readOnly = row.getBoolean(1);
            return row.wasNull() ? null : !readOnly;
        });
        String id = product + "_PRIMARY";
        String remedy = "REVIEW_" + product + "_PRIMARY_ENDPOINT";
        Check result;
        if (primary.failure() != null) result = new Check(id, Status.UNKNOWN, primary.failure(), remedy);
        else if (primary.value() == null) result = new Check(id, Status.UNKNOWN, "METADATA_VALUE_UNAVAILABLE", remedy);
        else if (primary.value()) result = new Check(id, Status.VERIFIED, product + "_WRITABLE_ENDPOINT_OBSERVED", null);
        else result = new Check(id, Status.FAILED, variant.primaryFailure(), remedy);
        return result.withVerification(Map.of(), variant.primarySql());
    }

    @Override public String metadataFailure(String product, SQLException failure) {
        if (!"MYSQL".equals(product)) return null;
        return switch (failure.getErrorCode()) {
            case 3024 -> "METADATA_DEADLINE_EXCEEDED";
            case 1044, 1142, 1143 -> "METADATA_ACCESS_DENIED";
            default -> null;
        };
    }
}
