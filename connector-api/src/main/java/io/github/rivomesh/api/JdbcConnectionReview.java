package io.github.rivomesh.api;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

/** Native SQL and evidence for connection admission under the host's read deadline. */
public interface JdbcConnectionReview {
    default int spiVersion() { return ConnectorProtocol.SPI.version(); }

    boolean supports(String product);

    /** For connection-bound V1 sources whose endpoint is stored in an older JDBC option group. */
    default String legacySourceUrlGroup(String product) { return null; }

    default String workspaceDatabasesSql() { return null; }
    default JdbcWorkspaceProvider.EditorDialect editorDialect() { return null; }

    default boolean visibleWorkspaceDatabase(String name) { return true; }

    default boolean matchesWorkspaceDriver(String driver) { return false; }

    default Map<String, String> workspaceConnectionDefaults() { return Map.of(); }

    default void requireWorkspace(String product) {}

    default void openWorkspace(Connection connection, String product) throws SQLException {}

    default String workspaceMismatch(String product, RuntimeException failure) { return null; }

    /** Recognizes driver errors caused by a requested JDBC statement cancellation. */
    default boolean workspaceStatementCancelled(SQLException failure) { return false; }

    /** Browse catalogs available on the same physical connection. */
    default JdbcWorkspaceProvider.CatalogDialect multiCatalogDialect() { return null; }

    default void verifyCatalog(Connection connection, String product) throws SQLException {}

    default String catalogReadOnlyTransaction(Connection connection, String product) throws SQLException { return null; }

    default String catalogQuote(String name) { throw new UnsupportedOperationException(); }

    default List<String> catalogPreviewFilters(String product) { return List.of(); }

    default boolean canPreviewCatalogTable(String product, String relationType) { return true; }

    default boolean requiresPreviewableColumn(String product) { return false; }

    default String catalogFailure(String product, SQLException failure) { return null; }

    default boolean catalogTimedOut(SQLException failure) { return false; }

    default boolean catalogAccessDenied(SQLException failure) { return false; }

    /** A catalog adapter can reuse the database scope rules of its JDBC protocol. */
    default boolean matchesCatalogPrefix(String endpointPrefix) { return false; }

    enum Purpose { PROBE, ROLE_REVIEW }

    default boolean verifiesEndpoint(String product) { return false; }

    default String inspect(Connection connection, String product, Purpose purpose) throws SQLException { return null; }

    default boolean fixedRoleProbe(String product) { return false; }

    default boolean journalReadiness(String product) { return false; }

    default boolean snapshotOnly(String product) { return false; }

    default String readinessSource(String product) { return product; }

    default JdbcWorkspaceProvider.RoleSql roleSql() { return null; }

    default JdbcSourceRoleReview.Check missingDatabase(String expected) { return null; }

    default JdbcSourceRoleReview.Check identity(String product, String version) { return null; }

    default JdbcSourceRoleReview.Check mismatch(String product) { return null; }

    default JdbcSourceRoleReview.Check destination(String product, JdbcSourceRoleReview.Reader reader) { return null; }

    default String metadataFailure(String product, SQLException failure) { return null; }
}
