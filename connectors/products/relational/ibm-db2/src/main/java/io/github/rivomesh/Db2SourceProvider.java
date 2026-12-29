package io.github.rivomesh;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.DatabaseSourceProvider;
import io.github.rivomesh.cdc.SourceAdapter;

import java.sql.SQLException;
import java.util.Set;

public final class Db2SourceProvider implements DatabaseSourceProvider.Configured<Db2SourceProvider.Settings>, io.github.rivomesh.api.CaptureProvider {
    @Override public java.util.Map<String,Factory> captureFactories() {
        var routes=new java.util.LinkedHashMap<String,Factory>(JdbcOutboxSource.factories(this,
                (source, db) -> new Settings(source, db, source.endpoint())));
        routes.put(Db2ContinuousSource.ROUTE,Db2ContinuousSource::open);
        return java.util.Collections.unmodifiableMap(routes);
    }

    @Override public final boolean transactionalOutbox() { return true; }

    public record Settings(NativeSettings source, String database, String endpoint) implements io.github.rivomesh.api.CaptureProvider.DatabaseSelection {}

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
        JdbcOutboxSource.validate(source);
        return null;
    }

    @Override public SourceAdapter open(Settings settings, DatabaseSourceProvider.Context context) throws Exception {
        var catalog = new Db2SnapshotSource(settings, context.jdbc());
        return JdbcOutboxSource.bind(settings.source(), context.maximumRows(), catalog, catalog::begin, null, true, JdbcSnapshotRows::quote);
    }

    @Override public Set<String> publicDiagnosticCodes() {
        var codes=new java.util.HashSet<>(Db2ContinuousSource.SDK_ERRORS);
        codes.addAll(Set.of("DB2_SOURCE_CONFIGURATION_INVALID", "DB2_SOURCE_SNAPSHOT_ONLY", "DB2_SOURCE_DATABASE_CHANGED",
                "DB2_SOURCE_TABLE_SCOPE_UNAVAILABLE", "DB2_SOURCE_POSITION_CHANGED", "DB2_SDK_READER_REQUIRED", "DB2_SDK_PAGE_INVALID"));
        return Set.copyOf(codes);
    }
}
