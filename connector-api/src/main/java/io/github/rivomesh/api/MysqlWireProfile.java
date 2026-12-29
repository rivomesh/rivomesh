package io.github.rivomesh.api;

import io.github.rivomesh.cdc.SourceAdapter;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collection;
import java.util.List;
import java.util.Map;

/** A native transactional deployment using the MySQL JDBC protocol. */
public interface MysqlWireProfile {
    default Map<String,CaptureProvider.Factory> nativeCaptureFactories() { return Map.of(); }

    record IdentityEvidence(String sql, String observed, String rejected) {}
    record ReceiptIdentity(String pipeline, String subscription) {}

    interface BaselineLock extends JdbcSessionWriter.BaselineLock {}

    @FunctionalInterface
    interface CatalogVisibility {
        void verify(Connection connection) throws Exception;
    }

    String product();
    Map<String, String> observe(Connection connection) throws SQLException;
    Map<String, String> openWriter(Connection connection) throws SQLException;
    boolean matchesProductName(String observed);
    IdentityEvidence identityEvidence();

    SourceAdapter openSnapshot(NativeSnapshotProvider.SourceSettings settings, String journalNamespace) throws Exception;
    boolean reservedSourceDatabase(String database);

    JdbcSqlTarget.ReceiptNames receiptNames(Connection connection, String metadata, Iterable<String> destinations,
                                           ReceiptIdentity identity, boolean existingOnly) throws SQLException;
    void verifyOwnership(Connection connection, String schema, JdbcSqlTarget.ReceiptNames names) throws SQLException;
    String receiptLayoutChanged();
    boolean tableExists(Connection connection, String database, String table) throws SQLException;
    boolean databaseExists(Connection connection, String database) throws SQLException;

    boolean transactionalEngine(String engine);
    String journalEnginePredicate();
    boolean retryable(Throwable failure);
    void verifySourcePair(Connection connection, String source) throws SQLException;

    void requireBaseline(Connection connection, CatalogVisibility visible) throws Exception;
    BaselineLock lockBaseline(Connection connection, Collection<String> relations) throws SQLException;
    void verifyBaselineControl(Connection connection, String database, String table) throws SQLException;
    void verifyBaselineBusiness(Connection connection, String database, String table) throws SQLException;

    JdbcWritePermissions writePermissions();
    List<String> previewColumnFilters();
    String browseFailure(SQLException error);
}
