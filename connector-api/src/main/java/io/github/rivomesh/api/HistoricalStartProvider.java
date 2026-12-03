package io.github.rivomesh.api;

import io.github.rivomesh.cdc.SourceAdapter;

/** Verifies an explicitly configured native history boundary before the host records its baseline. */
public interface HistoricalStartProvider {
    default int spiVersion() { return ConnectorProtocol.SPI.version(); }
    String sourceType();

    /** Check the bound source and its retained history without advancing either source or journal. */
    SourcePosition prove(SourceAdapter source) throws Exception;
}
