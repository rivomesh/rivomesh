package io.github.rivomesh.cdc;

import io.github.rivomesh.api.CatalogSnapshotProvider;
import io.github.rivomesh.api.NativeSnapshotProvider.Login;
import io.github.rivomesh.api.NativeSnapshotProvider.SinkSettings;
import io.github.rivomesh.api.NativeSnapshotProvider.SourceSettings;

import java.sql.SQLException;
import java.util.function.Predicate;

public final class StarRocksSnapshotProvider implements CatalogSnapshotProvider.Target {
    @Override
    public String product() {
        return "STARROCKS";
    }

    @Override
    public SourceAdapter open(SourceSettings settings, String journalNamespace) throws Exception {
        return new JdbcOlapSnapshotSource(product(), settings, StarRocksProfile::version,
                StarRocksProfile::olapEngine, settings.namespaces().contains(journalNamespace));
    }

    @Override
    public SinkAdapter openTarget(SinkSettings settings, PublicationStore store, Predicate<SQLException> retryPolicy)
            throws Exception {
        return new StarRocksSnapshotSink(settings, store, retryPolicy);
    }

    @Override
    public String checkTarget(Login login) throws Exception {
        return StarRocksSnapshotSink.check(login);
    }
}
