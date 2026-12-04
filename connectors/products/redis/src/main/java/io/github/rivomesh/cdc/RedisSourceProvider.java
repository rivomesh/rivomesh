package io.github.rivomesh.cdc;

import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.DatabaseSourceProvider;

import java.util.List;
import java.util.Map;

public final class RedisSourceProvider implements DatabaseSourceProvider<RedisSourceProvider.Settings> {
    public record Settings(RedisKeyValueSource.Settings connection, boolean standalone,
                           List<String> databases, Map<String, List<String>> tables) {}

    @Override
    public String product() {
        return RedisKeyValueSource.TYPE;
    }

    @Override
    public Class<Settings> settingsType() {
        return Settings.class;
    }

    @Override
    public String validate(Settings settings, int maximumRows) {
        var connection = settings.connection();
        if (connection == null || connection.clusterId() == null
                || !connection.clusterId().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}") || !settings.standalone())
            throw new IllegalArgumentException("REDIS_SOURCE_CONFIGURATION_INVALID");
        RedisKeyValueSource.address(connection.endpoint());
        String database = RedisKeyValueSource.DATABASE;
        if (!settings.databases().equals(List.of(database)) || !settings.tables().isEmpty()
                && !settings.tables().equals(Map.of(database, List.of(RedisKeyValueSource.TABLE))))
            throw new IllegalArgumentException("REDIS_SOURCE_DATABASE_SCOPE_INVALID");
        return null;
    }

    @Override
    public SourceAdapter open(Settings settings, Context context) throws SyncFailure {
        return new RedisKeyValueSource(settings.connection());
    }
}
