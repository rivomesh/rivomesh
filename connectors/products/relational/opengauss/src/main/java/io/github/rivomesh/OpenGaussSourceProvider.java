package io.github.rivomesh;

import io.github.rivomesh.api.DatabaseSourceProvider;
import io.github.rivomesh.api.JdbcWorkspaceProvider.SourceCondition;
import io.github.rivomesh.api.JdbcWorkspaceProvider.SourceReadiness;
import io.github.rivomesh.cdc.SourceAdapter;
import java.util.List;

public final class OpenGaussSourceProvider implements DatabaseSourceProvider.Configured<OpenGaussSourceProvider.Settings> {
    public record Settings(GaussDbSnapshotSettings.Login login, String publication, String slotPrefix,
                           boolean unsupportedOptions, List<String> targetEngines) {}

    @Override public List<SourceReadiness> readinessChecks() {
        return List.of(new SourceReadiness("""
                SELECT pg_catalog.current_setting('sql_compatibility'), pg_catalog.current_setting('server_encoding'),
                           pg_catalog.current_setting('wal_level'), pg_catalog.current_setting('enable_subscription'),
                           pg_catalog.pg_is_in_recovery()
                """, List.of(
                new SourceCondition("OPENGAUSS_PRIMARY", "OPENGAUSS_SERVER_OUT_OF_RECOVERY",
                        "OPENGAUSS_SERVER_IN_RECOVERY", "SELECT_OPENGAUSS_PRIMARY",
                        row -> primary(row)),
                new SourceCondition("OPENGAUSS_PG_COMPATIBILITY", "OPENGAUSS_PG_COMPATIBILITY_OBSERVED",
                        "OPENGAUSS_COMPATIBILITY_MISMATCH", "SELECT_OPENGAUSS_PG_DATABASE",
                        row -> equal("PG", row.getString(1))),
                new SourceCondition("OPENGAUSS_UTF8", "OPENGAUSS_UTF8_OBSERVED",
                        "OPENGAUSS_ENCODING_MISMATCH", "SELECT_OPENGAUSS_UTF8_DATABASE",
                        row -> equal("UTF8", row.getString(2))),
                new SourceCondition("OPENGAUSS_LOGICAL_WAL", "OPENGAUSS_LOGICAL_WAL_OBSERVED",
                        "OPENGAUSS_WAL_LEVEL_MISMATCH", "ENABLE_OPENGAUSS_LOGICAL_WAL",
                        row -> equal("logical", row.getString(3))),
                new SourceCondition("OPENGAUSS_SUBSCRIPTION", "OPENGAUSS_SUBSCRIPTION_ENABLED",
                        "OPENGAUSS_SUBSCRIPTION_DISABLED", "ENABLE_OPENGAUSS_SUBSCRIPTION",
                        row -> equal("on", row.getString(4))))));
    }

    private static Boolean equal(String expected, String actual) {
        return actual == null ? null : expected.equalsIgnoreCase(actual);
    }

    private static Boolean primary(java.sql.ResultSet row) throws java.sql.SQLException {
        boolean recovery = row.getBoolean(5);
        return row.wasNull() ? null : !recovery;
    }

    @Override public String product() { return OpenGaussCdcSource.TYPE; }

    @Override public Settings settings(NativeSettings source, String database, com.fasterxml.jackson.databind.JsonNode options) {
        boolean unsupported = java.util.stream.Stream.of("failoverSlot", "captureSecondaryIndexes", "commonCutValidation")
                .anyMatch(field -> options.path(field).asBoolean(false))
                || java.util.stream.Stream.of("startLsn", "startSlot", "startSystemId", "startTimeline")
                    .anyMatch(options::hasNonNull);
        String publication = options.path("publication").textValue();
        var login = new GaussDbSnapshotSettings.Login(options.path("url").textValue(), database,
                source.username(), source.credential(), source.clusterId(), source.topology(), source.expectedVersion(),
                source.noPeerNodes(), publication != null || unsupported);
        return new Settings(login, publication, options.path("slotPrefix").textValue(), unsupported, List.of());
    }

    @Override public Class<Settings> settingsType() { return Settings.class; }

    @Override public String validate(Settings settings, int maximumRows) {
        OpenGaussCdcSource.validate(settings, maximumRows);
        return null;
    }

    @Override public SourceAdapter open(Settings settings, Context context) throws Exception {
        return new OpenGaussCdcSource(settings, context);
    }
}
