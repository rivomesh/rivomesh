package io.github.rivomesh.fixture.jdbc;

import io.github.rivomesh.PostgresSourceSettings;
import io.github.rivomesh.PostgresqlSourceProvider;
import io.github.rivomesh.api.DatabaseSourceProvider;
import io.github.rivomesh.cdc.SourceAdapter;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.URI;

/** Registers the same physical PostgreSQL capture under a new independent source product. */
public final class JdbcFeedbackSourceFixture implements DatabaseSourceProvider<DatabaseSourceProvider.NativeSettings> {
    public static final String PRODUCT = "RIVOMESH_FEEDBACK_SOURCE";
    private final PostgresqlSourceProvider delegate = new PostgresqlSourceProvider();

    @Override public String product() { return PRODUCT; }
    @Override public Class<NativeSettings> settingsType() { return NativeSettings.class; }
    @Override public boolean requiresOpenedJdbcIdentity() { return true; }

    @Override public SourceAdapter open(NativeSettings settings, Context context) throws Exception {
        String database = URI.create(settings.endpoint().substring(5)).getPath().substring(1);
        var options = new PostgresSourceSettings.Options(settings.endpoint(), "fixture_publication", "feedback_slot",
                false, false, false, null, null, null, null);
        var source = delegate.open(new PostgresSourceSettings(settings.clusterId(), database, settings.username(),
                settings.credential(), settings.expectedVersion(), settings.singlePrimary(), options), context);
        return (SourceAdapter) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{SourceAdapter.class},
                (proxy, method, values) -> {
                    if ("type".equals(method.getName())) return PRODUCT;
                    try {
                        return method.invoke(source, values);
                    } catch (InvocationTargetException error) {
                        throw error.getCause();
                    }
                });
    }
}
