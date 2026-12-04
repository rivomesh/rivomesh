package io.github.rivomesh;

import io.github.rivomesh.api.DatabaseSourceProvider;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.MongoSnapshotSource.Settings;

public final class MongoSourceProvider implements DatabaseSourceProvider<Settings> {
    @Override
    public String product() {
        return MongoSnapshotSource.TYPE;
    }

    @Override
    public Class<Settings> settingsType() {
        return Settings.class;
    }

    @Override
    public String validate(Settings settings, int maximumRows) {
        MongoSnapshotSource.validate(settings);
        return null;
    }

    @Override
    public SourceAdapter open(Settings settings, Context context) throws SyncFailure {
        return new MongoSnapshotSource(settings, context.generation());
    }
}
