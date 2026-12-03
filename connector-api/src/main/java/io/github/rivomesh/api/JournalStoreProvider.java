package io.github.rivomesh.api;

import java.sql.Connection;
import java.sql.SQLException;

/** Native database profile behind the host-owned journal transaction and lease protocol. */
public interface JournalStoreProvider {
    record Profile(String product, String id) {}
    record Observation(String version, boolean writable) {}

    default int spiVersion() { return ConnectorProtocol.SPI.version(); }
    Profile profile();
    Observation inspect(Connection connection) throws SQLException;
    void requireCurrentLayout(Connection connection, String namespace) throws SQLException;
}
