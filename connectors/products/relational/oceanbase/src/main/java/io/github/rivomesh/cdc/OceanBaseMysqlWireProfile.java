package io.github.rivomesh.cdc;

import io.github.rivomesh.MysqlCatalogSnapshot;
import io.github.rivomesh.api.JdbcSessionWriter;
import io.github.rivomesh.api.JdbcSqlTarget;
import io.github.rivomesh.api.MysqlWireProfile;
import io.github.rivomesh.api.NativeSnapshotProvider;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collection;
import java.util.List;
import java.util.Map;

public final class OceanBaseMysqlWireProfile implements MysqlWireProfile, JdbcSessionWriter {
    @Override public Map<String,io.github.rivomesh.api.CaptureProvider.Factory> nativeCaptureFactories() {
        return Map.of("OBCDC_V1", c -> new io.github.rivomesh.OceanBaseLogSource(
                (MysqlCatalogSnapshot) openSnapshot(c.settings(), c.journalNamespace()), c));
    }

    @Override public String product() { return "OCEANBASE"; }

    @Override public Map<String, String> observe(Connection connection) throws SQLException {
        return OceanBaseProfile.observe(connection);
    }

    @Override public Map<String, String> openWriter(Connection connection) throws SQLException {
        return OceanBaseProfile.check(connection);
    }

    @Override public boolean matchesProductName(String observed) { return observed.contains("oceanbase"); }

    @Override public IdentityEvidence identityEvidence() {
        return new IdentityEvidence(OceanBaseProfile.IDENTITY_SQL, "OCEANBASE_MYSQL_USER_TENANT_OBSERVED",
                OceanBaseProfile.USER_TENANT_REQUIRED);
    }

    @Override public SourceAdapter openSnapshot(NativeSnapshotProvider.SourceSettings settings, String journalNamespace) throws Exception {
        return new MysqlCatalogSnapshot(product(), settings, OceanBaseProfile.snapshot(), journalNamespace);
    }

    @Override public boolean reservedSourceDatabase(String database) { return "oceanbase".equalsIgnoreCase(database); }

    @Override public JdbcSqlTarget.ReceiptNames receiptNames(Connection connection, String metadata, Iterable<String> destinations,
                                                             ReceiptIdentity identity, boolean existingOnly) throws SQLException {
        var layout = OceanBaseTargetLayout.select(connection, metadata, destinations, identity == null ? null : identity.pipeline(),
                identity == null ? null : identity.subscription(), existingOnly);
        return layout.names();
    }

    @Override public JdbcSqlTarget.ReceiptNames selectReceiptNames(Connection connection, String metadata,
            Iterable<String> destinations, JdbcSqlTarget.ReceiptIdentity identity, boolean existingOnly) throws SQLException {
        var historic = identity == null ? null : new ReceiptIdentity(identity.pipelineId(), identity.subscriptionId());
        return receiptNames(connection, metadata, destinations, historic, existingOnly);
    }

    @Override public void verifyOwnership(Connection connection, String schema, JdbcSqlTarget.ReceiptNames names) throws SQLException {
        OceanBaseTargetLayout.requireOwnership(connection, schema,
                names.current() ? OceanBaseTargetLayout.Layout.CURRENT : OceanBaseTargetLayout.Layout.LEGACY);
    }

    @Override public String receiptLayoutChanged() { return "OCEANBASE_TARGET_LAYOUT_CHANGED"; }

    @Override public boolean tableExists(Connection connection, String database, String table) throws SQLException {
        return OceanBaseProfile.tableExists(connection, database, table);
    }

    @Override public boolean databaseExists(Connection connection, String database) throws SQLException {
        return OceanBaseProfile.databaseExists(connection, database);
    }

    @Override public boolean transactionalEngine(String engine) {
        return "InnoDB".equalsIgnoreCase(engine) || "OceanBase".equalsIgnoreCase(engine);
    }

    @Override public String journalEnginePredicate() { return "ENGINE IN ('InnoDB','OceanBase')"; }
    @Override public boolean retryable(Throwable failure) { return OceanBaseProfile.retryable(failure); }

    @Override public void verifySourcePair(Connection connection, String source) throws SQLException {
        OceanBaseProfile.checkSourceCollation(connection, source);
    }

    @Override public void requireBaseline(Connection connection, CatalogVisibility visible) throws Exception {
        OceanBaseExistingBaseline.requireProfile(connection, visible::verify);
    }

    @Override public MysqlWireProfile.BaselineLock lockBaseline(Connection connection, Collection<String> relations) throws SQLException {
        return OceanBaseExistingBaseline.lock(connection, relations);
    }

    @Override public void requireExistingBaseline(Connection connection) throws Exception {
        requireBaseline(connection, MysqlMetadataVisibility::requireRepairVisibility);
    }

    @Override public MysqlWireProfile.BaselineLock lockExistingBaseline(Connection connection, Collection<String> relations) throws SQLException {
        return lockBaseline(connection, relations);
    }

    @Override public void verifyBaselineControl(Connection connection, String database, String table) throws SQLException {
        OceanBaseExistingBaseline.requireDependencies(connection, database, table);
    }

    @Override public void verifyBaselineBusiness(Connection connection, String database, String table) throws SQLException {
        OceanBaseExistingBaseline.requirePlainBusinessTable(connection, database, table);
    }

    @Override public io.github.rivomesh.api.JdbcWritePermissions writePermissions() { return new OceanBaseWritePermissions(); }

    @Override public List<String> previewColumnFilters() {
        return List.of("FIND_IN_SET('select', LOWER(privileges)) > 0", "generation_expression = ''");
    }

    @Override public String browseFailure(SQLException error) {
        return "0A000".equals(error.getSQLState()) || error.getErrorCode() == 1193 || error.getErrorCode() == 1305
                ? "CONNECTION_EXPLORER_PROFILE_MISMATCH" : null;
    }
}
