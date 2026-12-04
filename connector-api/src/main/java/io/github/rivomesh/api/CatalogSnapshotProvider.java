package io.github.rivomesh.api;

import io.github.rivomesh.cdc.PublicationStore;
import io.github.rivomesh.cdc.SinkAdapter;
import io.github.rivomesh.cdc.SourceAdapter;

import java.sql.SQLException;
import java.util.function.Predicate;

/** Opens a catalog-based snapshot with the product's native identity and read protocol. */
public interface CatalogSnapshotProvider {
    String product();

    default int spiVersion() {
        return ConnectorProtocol.SPI.version();
    }

    SourceAdapter open(NativeSnapshotProvider.SourceSettings settings, String journalNamespace) throws Exception;

    /** A native full-snapshot publisher using the host's publication store and JDBC retry policy. */
    interface Target extends CatalogSnapshotProvider {
        SinkAdapter openTarget(NativeSnapshotProvider.SinkSettings settings, PublicationStore store,
                               Predicate<SQLException> retryPolicy) throws Exception;

        String checkTarget(NativeSnapshotProvider.Login login) throws Exception;
    }
}
