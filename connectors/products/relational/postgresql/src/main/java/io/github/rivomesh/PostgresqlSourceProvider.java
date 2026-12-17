package io.github.rivomesh;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.TaskScope;
import io.github.rivomesh.api.DatabaseSourceProvider;
import io.github.rivomesh.api.JdbcTableCatalog;
import io.github.rivomesh.api.NativeSnapshotProvider;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.PostgresJournalEvidence;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Set;

public final class PostgresqlSourceProvider implements DatabaseSourceProvider.Configured<PostgresSourceSettings> {
    @Override public java.util.Set<String> publicDiagnosticCodes() {
        return java.util.Set.of("POSTGRESQL_PUBLICATION_TRUNCATE_REQUIRED");
    }

    @Override
    public String product() {
        return "POSTGRESQL";
    }

    @Override
    public List<String> workerDependencies() {
        return List.of("org.postgresql.Driver", "org.postgresql.replication.PGReplicationStream");
    }

    @Override
    public Class<PostgresSourceSettings> settingsType() {
        return PostgresSourceSettings.class;
    }

    @Override public ObjectScope objectScope() {
        return new ObjectScope(ObjectLevel.SCHEMA, true, false, "jdbc:postgresql://");
    }

    @Override public Set<String> legacyWizardTargets() {
        return Set.of("POSTGRESQL", "MYSQL", "POLARDB", "MARIADB", "PERCONA_SERVER", "TIDB", "OCEANBASE",
                "HIVE", "GAUSS", "OPENGAUSS", "GAUSSDB", "KINGBASE", "DM", "GBASE_8C", "ORACLE", "SQLSERVER");
    }

    @Override public CaptureWizard captureWizard() {
        return new CaptureWizard("postgresql", true, true, true, true, true);
    }

    @Override public boolean requiresOpenedJdbcIdentity() { return true; }

    @Override public JournalEvidence journalEvidence() { return new JournalEvidence(true, true); }

    @Override public RecoveryCatalog recoveryCatalog() { return PostgresSourceCatalogReview.PROFILE; }

    @Override public io.github.rivomesh.api.SourceRecoveryApprovalProvider recoveryApproval() {
        return new io.github.rivomesh.cdc.PostgresTruncateApproval();
    }

    @Override public List<FailureEvidence<?>> failureEvidence() { return PostgresJournalEvidence.PROFILES; }

    @Override
    public PostgresSourceSettings settings(DatabaseSourceProvider.NativeSettings source, String database, JsonNode options) {
        var profile = options == null || options.isNull() ? null : io.github.rivomesh.cdc.Codec.JSON.convertValue(
                options, PostgresSourceSettings.Options.class);
        return new PostgresSourceSettings(source.clusterId(), database, source.username(), source.credential(),
                source.expectedVersion(), source.singlePrimary(), profile);
    }

    @Override
    public String validate(PostgresSourceSettings settings, int maximumRows) {
        return PostgresqlCdcSource.validate(settings, maximumRows);
    }

    @Override
    public Connection openInspection(PostgresSourceSettings settings, NativeSnapshotProvider.JdbcAccess jdbc)
            throws SQLException {
        return jdbc.open("org.postgresql.Driver", settings.options().url(), settings.username(), settings.password(), Map.of());
    }

    @Override public JdbcTableCatalog tableCatalog() { return PostgresqlTableCatalog::tables; }

    @Override
    public SourceAdapter open(PostgresSourceSettings settings, Context context) throws Exception {
        return new PostgresqlCdcSource(settings, context.pipelineId(), context.generation(), context.databases(),
                context.maximumRows(), context.jdbc(),
                context.tables());
    }

    private static final java.util.Set<String> DESTINATIONS = java.util.Set.of(
            "POSTGRESQL", "MYSQL", "OCEANBASE", "KINGBASE", "DM", "GBASE_8C",
            "ORACLE", "SQLSERVER", "IBM_DB2", "MONGODB", "REDIS", "PARQUET");

    @Override
    public void validateTask(TaskScope.Source scope) {
        for (var target : scope.targets()) {
            if (target == null || target.engine() == null) continue;
            if (!DESTINATIONS.contains(target.engine()) && !target.mysqlVariant() && !target.materialized()
                    && !target.gaussFamily() && !target.nativeSnapshot() && !target.fileSnapshot()
                    && !target.postgresMpp() && !target.messaging() && !target.stateful() && !target.providedJdbc())
                throw new IllegalStateException("POSTGRESQL_SOURCE_TARGET_PROFILE_UNAVAILABLE");
        }
    }

    @Override public boolean supportsCommonCutValidation() { return true; }
}
