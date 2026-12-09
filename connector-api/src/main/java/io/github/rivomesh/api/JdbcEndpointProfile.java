package io.github.rivomesh.api;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;

/** Native identity checks for JDBC endpoints with separate catalog and writable profiles. */
public interface JdbcEndpointProfile {
    enum Purpose { OBSERVE, CATALOG, WRITE }

    default int spiVersion() { return ConnectorProtocol.SPI.version(); }
    String product();
    Map<String, String> inspect(Connection connection, Purpose purpose) throws SQLException;
    default String unqualifiedWriteCode() { return null; }
    default boolean allowsRoleProbeSessionSetup(Map<String, String> identity) { return true; }
    default boolean blocksSnapshotStart(String code) { return false; }
    default boolean checksTargetPairing() { return false; }
}
