package io.github.rivomesh;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.DatabaseSourceProvider;
import io.github.rivomesh.cdc.SourceAdapter;

import java.sql.SQLException;
import java.util.Set;

public final class Db2SourceProvider implements DatabaseSourceProvider.Configured<Db2SourceProvider.Settings> {
    public record Settings(NativeSettings source, String database, String endpoint) {}

    @Override public String product() { return Db2ConnectionProfile.PRODUCT; }
    @Override public Class<Settings> settingsType() { return Settings.class; }

    @Override public Settings settings(NativeSettings source, String database, JsonNode options) {
        return new Settings(source, database, options.path("url").textValue());
    }

    @Override public String validate(Settings settings, int maximumRows) {
        var source = settings.source();
        if (!Db2ConnectionProfile.INSTANCE.validEndpoint(settings.endpoint()) || settings.database() == null
                || settings.database().isBlank() || source.username() == null || source.username().isBlank()
                || source.clusterId() == null || !source.clusterId().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                || !source.noPeerNodes())
            throw new IllegalArgumentException("DB2_SOURCE_CONFIGURATION_INVALID");
        if (source.streaming()) throw new IllegalArgumentException("DB2_SOURCE_SNAPSHOT_ONLY");
        return null;
    }

    @Override public SourceAdapter open(Settings settings, Context context) throws SQLException {
        return new Db2SnapshotSource(settings, context.jdbc());
    }

    @Override public Set<String> publicDiagnosticCodes() {
        return Set.of("DB2_SOURCE_CONFIGURATION_INVALID", "DB2_SOURCE_SNAPSHOT_ONLY", "DB2_SOURCE_DATABASE_CHANGED",
                "DB2_SOURCE_TABLE_SCOPE_UNAVAILABLE", "DB2_SOURCE_POSITION_CHANGED");
    }
}
