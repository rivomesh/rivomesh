package io.github.rivomesh.api;

import java.util.Map;

/** Shared JDBC URL grammar for endpoint identity and connection diagnostics. */
public interface JdbcUrlProtocol {
    default int spiVersion() { return ConnectorProtocol.SPI.version(); }

    String prefix();
    String driver();
    int defaultPort();
    String database(String url);

    default Map<String, String> observationProperties(int timeoutMillis) { return Map.of(); }
}
