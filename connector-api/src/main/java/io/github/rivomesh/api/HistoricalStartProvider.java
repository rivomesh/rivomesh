package io.github.rivomesh.api;

import io.github.rivomesh.cdc.SourceAdapter;

/** Verifies an explicitly configured native history boundary before the host records its baseline. */
public interface HistoricalStartProvider {
    /** A V1 root property which predates the source options object. */
    interface FlatOption {
        default int spiVersion() { return ConnectorProtocol.SPI.version(); }
        String sourceType();
        String property();
        String unsupportedProfileCode();
        String normalize(String value, String topology, String expectedVersion, boolean incrementalMessageTargets);
        String expectedVersionFromObservation(String version);
        SourcePosition prove(SourceAdapter source, String value, SourcePosition beforeDiscovery) throws Exception;
    }

    default int spiVersion() { return ConnectorProtocol.SPI.version(); }
    String sourceType();

    /** Check the bound source and its retained history without advancing either source or journal. */
    SourcePosition prove(SourceAdapter source) throws Exception;

    default java.util.Map<String, Object> preview(SourceAdapter source, boolean explicitlyConfigured,
                                                 java.util.List<io.github.rivomesh.cdc.TableSchema> tables) throws Exception {
        return java.util.Map.of();
    }
}
