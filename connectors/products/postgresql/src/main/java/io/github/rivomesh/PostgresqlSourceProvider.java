package io.github.rivomesh;

import io.github.rivomesh.api.DatabaseSourceProvider;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.PostgresqlCdcSource.Settings;

import java.util.Map;

public final class PostgresqlSourceProvider implements DatabaseSourceProvider<Settings> {
    @Override
    public String product() {
        return "POSTGRESQL";
    }

    @Override
    public Class<Settings> settingsType() {
        return Settings.class;
    }

    @Override
    public String validate(Settings settings, int maximumRows) {
        return PostgresqlCdcSource.validate(settings, maximumRows);
    }

    @Override
    public SourceAdapter open(Settings settings, Context context) throws Exception {
        return new PostgresqlCdcSource(settings, context.pipelineId(), context.generation(), context.databases(),
                context.maximumRows(), (driver, url, user, password) -> context.jdbc().open(driver, url, user, password, Map.of()),
                context.tables());
    }
}
