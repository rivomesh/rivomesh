package io.github.rivomesh.cdc;

import io.github.rivomesh.api.CatalogSnapshotProvider;
import io.github.rivomesh.api.NativeSnapshotProvider.SourceSettings;

public final class DorisSourceProvider implements CatalogSnapshotProvider {
    @Override
    public String product() {
        return "DORIS";
    }

    @Override
    public SourceAdapter open(SourceSettings settings, String journalNamespace) throws Exception {
        return new JdbcOlapSnapshotSource(product(), settings, DorisSourceProfile::version,
                engine -> "Doris".equalsIgnoreCase(engine) || "OLAP".equalsIgnoreCase(engine), false);
    }
}
