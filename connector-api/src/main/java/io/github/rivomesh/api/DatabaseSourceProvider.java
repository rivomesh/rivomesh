package io.github.rivomesh.api;

import io.github.rivomesh.cdc.SourceAdapter;

import java.util.List;
import java.util.Map;

/** Database capture through an explicitly typed product profile. */
public interface DatabaseSourceProvider<S> {
    record Context(String pipelineId, String generation, int maximumRows, List<String> databases,
                   Map<String, List<String>> tables, NativeSnapshotProvider.JdbcAccess jdbc) {}

    String product();
    Class<S> settingsType();

    default int spiVersion() {
        return ConnectorProtocol.SPI.version();
    }

    /** Returns the normalized historical start position when the configuration declares one. */
    default String validate(S settings, int maximumRows) {
        return null;
    }

    SourceAdapter open(S settings, Context context) throws Exception;
}
