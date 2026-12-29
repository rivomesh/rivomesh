package io.github.rivomesh;

import io.github.rivomesh.api.DatabaseSourceProvider;
import io.github.rivomesh.api.TaskScope;
import io.github.rivomesh.cdc.HiveRows;
import io.github.rivomesh.cdc.SourceAdapter;

public final class HiveSourceProvider implements io.github.rivomesh.api.PublishedAppendFeed.Database {
    @Override public String product() { return "HIVE"; }
    @Override public Class<NativeSettings> settingsType() { return NativeSettings.class; }

    @Override public String validate(NativeSettings settings, int maximumRows) {
        if (settings.endpoint() == null || settings.username() == null || settings.username().isBlank()
                || settings.clusterId() == null || !settings.clusterId().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                || !settings.singlePrimary())
            throw new IllegalArgumentException("HIVE_SOURCE_CONFIGURATION_INVALID");
        if (settings.streaming()) io.github.rivomesh.api.PublishedAppendFeed.validate(settings.databases(),settings.tables());
        settings.databases().forEach(HiveRows::q);
        try (var ignored = HiveSnapshotSource.client(settings)) {
            return null;
        }
    }

    @Override public void validateTask(TaskScope.Source scope) {
        if (scope.targets().stream().anyMatch(target -> target.materialized() || target.messaging()))
            throw new IllegalArgumentException("CATALOG_ANALYTICAL_SOURCE_TARGET_UNSUPPORTED");
    }

    @Override public SourceAdapter open(NativeSettings settings, DatabaseSourceProvider.Context context) throws Exception {
        var base = new HiveSnapshotSource(settings);
        if (!settings.streaming()) return base;
        return io.github.rivomesh.api.PublishedAppendFeed.find(product()).attach(base,settings.endpoint(),
                settings.username(),settings.credential(),settings.clusterId(),context.maximumRows());
    }
}
