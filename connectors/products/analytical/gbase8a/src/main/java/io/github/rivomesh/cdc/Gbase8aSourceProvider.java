package io.github.rivomesh.cdc;

import io.github.rivomesh.api.DatabaseSourceProvider;
import io.github.rivomesh.api.NativeSnapshotProvider;
import io.github.rivomesh.api.TaskScope;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

public final class Gbase8aSourceProvider implements io.github.rivomesh.api.PublishedAppendFeed.Database {
    private static final Set<String> SYSTEM_DATABASES =
            Set.of("mysql", "sys", "performance_schema", "information_schema", "system", "__internal_schema", "gbase");

    @Override public String product() { return "GBASE_8A"; }
    @Override public Class<NativeSettings> settingsType() { return NativeSettings.class; }

    @Override public String validate(NativeSettings settings, int maximumRows) {
        if (settings.endpoint() == null || settings.username() == null || settings.username().isBlank()
                || settings.clusterId() == null || !settings.clusterId().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                || !settings.singlePrimary())
            throw new IllegalArgumentException("CATALOG_SOURCE_CONFIGURATION_INVALID");
        if (!settings.endpoint().startsWith("jdbc:gbase://")) throw new IllegalArgumentException("TARGET_URL_INVALID");
        if (settings.streaming()) io.github.rivomesh.api.PublishedAppendFeed.validate(settings.databases(),settings.tables());
        if (settings.databases().stream().anyMatch(database -> SYSTEM_DATABASES.contains(database.toLowerCase(Locale.ROOT))))
            throw new IllegalArgumentException("CATALOG_SOURCE_SCOPE_UNAVAILABLE");
        return null;
    }

    @Override public void validateTask(TaskScope.Source scope) {
        if (scope.targets().stream().anyMatch(target -> target != null && (target.materialized() || target.messaging())))
            throw new IllegalArgumentException("CATALOG_ANALYTICAL_SOURCE_TARGET_UNSUPPORTED");
    }

    @Override public SourceAdapter open(NativeSettings settings, DatabaseSourceProvider.Context context) throws Exception {
        var login = new NativeSnapshotProvider.Login(settings.endpoint(), settings.username(), settings.credential(),
                (driver, url, user, password, options) -> Gbase8aJdbc.open(url, user, password, options));
        var source = new NativeSnapshotProvider.SourceSettings(login, settings.clusterId(), settings.expectedVersion(),
                settings.databases(), settings.tables());
        var base = new JdbcOlapSnapshotSource(product(), source, Gbase8aSourceProvider::version, "EXPRESS"::equalsIgnoreCase,
                false, Gbase8aMaterializer.DRIVER, Map.of("connectTimeout", "5000", "socketTimeout", "60000"), true);
        if (!settings.streaming()) return base;
        return io.github.rivomesh.api.PublishedAppendFeed.find(product()).attach(base,settings.endpoint(),
                settings.username(),settings.credential(),settings.clusterId(),context.maximumRows());
    }

    public static String version(Connection db) throws SQLException {
        if (!"GBase".equals(db.getMetaData().getDatabaseProductName()))
            throw new IllegalStateException("GBASE8A_VERSION_UNSUPPORTED");
        try (var query = db.createStatement(); var row = query.executeQuery("SELECT VERSION()")) {
            if (!row.next() || row.getString(1) == null)
                throw new IllegalStateException("CATALOG_SOURCE_IDENTITY_UNAVAILABLE");
            var version = row.getString(1);
            if (!version.matches("9[.]5[.]3[.]28[.]12[0-9a-f]{10}"))
                throw new IllegalStateException("GBASE8A_VERSION_UNSUPPORTED");
            return version;
        }
    }
}
