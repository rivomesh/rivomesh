package io.github.rivomesh.api;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.cdc.PublicationStore;
import io.github.rivomesh.cdc.PublishedAppendSource;
import io.github.rivomesh.cdc.PublishedBatchFeed;
import io.github.rivomesh.cdc.SinkAdapter;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Native snapshots with product-specific identities and a host-owned journal. */
public interface NativeSnapshotProvider extends CaptureProvider {
    default boolean workspaceMetrics() { return false; }
    String KIND = "NATIVE_SNAPSHOT";

    enum Workspace { QUERY, SELECT, JDBC }

    record Profile(String product, String id, String errorPrefix, String objectKind, Workspace workspace) {
        public Optional<FidelityProvider.Description> describeJsonPair(FidelityProvider.Scope scope, String logicalType) {
            if (!scope.product().equals(product) || !scope.version().equals(id) || !scope.stableResourceId().equals(id)
                    || !"PAIR".equals(scope.dialect()) || !"SINGLE".equals(scope.topology()) || !"1".equals(scope.revision()))
                return Optional.empty();
            var root = new FidelityProvider.Descriptor("PAIR", product, id, logicalType, Map.of("peer", product), List.of(), "JSON");
            return Optional.of(new FidelityProvider.Description(1, scope, root));
        }
    }

    /** Optional release evidence for a source or destination role. */
    record CatalogEvidence(ConnectorCapability.Status status, String note, String noteZh,
                           List<ConnectorCapability.Profile> profiles) {
        public CatalogEvidence { profiles = List.copyOf(profiles); }
    }

    record LocalizedText(String zh, String en) {}

    /** Product directory presentation and optional same-origin logo packaged in this provider JAR. */
    record ConsoleBrand(String name, String category, String website, String logoResource, boolean dataWorkspaceButton) {}

    record IntegerTargetOption(String key, int minimum, int maximum, LocalizedText label) {}


    /**
     * Optional data-only console presentation. Label keys describe their UI purpose, and error codes
     * belong to this provider's error prefix. Mapping patterns use the common Java and browser syntax.
     * Providers still validate endpoints, object selection, and target settings on the server.
     */
    record ConsoleHints(String endpointExample, List<String> endpointPrefixes, boolean tablesOnly,
                        String mappingPattern, String mappingError, String workspaceExample,
                        Map<String, LocalizedText> labels, Map<String, LocalizedText> errors) {
        public ConsoleHints {
            endpointPrefixes = List.copyOf(endpointPrefixes);
            labels = Map.copyOf(labels);
            errors = Map.copyOf(errors);
        }
    }

    /** Preserve the executor's JDBC driver selection and connection policy. */
    @FunctionalInterface
    interface JdbcAccess {
        Connection open(String driver, String url, String user, String password, Map<String, String> options) throws SQLException;

        /** Optional per-endpoint trust for capture clients that do not use JDBC sockets. */
        default javax.net.ssl.SSLSocketFactory managedSslSocketFactory(String url) throws SQLException { return null; }
    }

    record Login(String endpoint, String username, String credential, JdbcAccess jdbc) {
        @Override public String toString() { return "Native snapshot login"; }
    }

    record SourceSettings(Login login, String clusterId, String expectedVersion, List<String> namespaces,
                          Map<String, List<String>> sourceTables, boolean sameProduct) {
        public SourceSettings(Login login, String clusterId, String expectedVersion, List<String> namespaces,
                              Map<String, List<String>> sourceTables) {
            this(login, clusterId, expectedVersion, namespaces, sourceTables, false);
        }
        public SourceSettings {
            namespaces = List.copyOf(namespaces);
            var selected = new LinkedHashMap<String, List<String>>();
            sourceTables.forEach((namespace, tables) -> selected.put(namespace, List.copyOf(tables)));
            sourceTables = Map.copyOf(selected);
        }

        /** The provider may infer a table from the namespace when no table is selected. */
        public void requireSingleChangeScope() {
            if (namespaces.size() != 1 || sourceTables.values().stream().mapToInt(List::size).sum() > 1)
                throw new IllegalArgumentException("CATALOG_CHANGE_TABLE_REQUIRED");
        }
    }

    record SinkSettings(Login login, String subscriptionId, String fingerprint, String metadataNamespace,
                        Map<String, String> mappings, Map<String, String> options, boolean incremental) {
        public SinkSettings(Login login,String subscriptionId,String fingerprint,String metadataNamespace,
                            Map<String,String> mappings,Map<String,String> options){
            this(login,subscriptionId,fingerprint,metadataNamespace,mappings,options,false);
        }
        public SinkSettings {
            mappings = Map.copyOf(mappings);
            options = Map.copyOf(options);
        }
    }

    record CatalogSelection(String catalog, String schema, String table, String after, int limit) {}
    record CatalogItem(String name, String kind, Integer ordinal) {}
    record Preview(List<String> columns, List<List<String>> rows, boolean truncated) {
        public static final int CELL_LIMIT = 8_192;

        /** Bounds preview text in UTF-16 units while keeping complete code points. */
        public static String clipCell(String value) {
            if (value == null || value.length() <= CELL_LIMIT) return value;
            int end = Character.isSurrogatePair(value.charAt(CELL_LIMIT - 1), value.charAt(CELL_LIMIT))
                    ? CELL_LIMIT - 1 : CELL_LIMIT;
            return value.substring(0, end);
        }
    }

    default int spiVersion() { return ConnectorProtocol.SPI.version(); }
    Profile profile();

    default boolean supportsSink() { return true; }

    /** Whether the saved connection can browse columns for a selected table. */
    default boolean catalogColumns() { return false; }

    /** Optional ordered change feed, independent of the snapshot-only endpoint. */
    default String sinkChangeProtocol(){return null;}
    /** Single-resource feeds with a published batch manifest and product-specific record lookup. */
    interface SingleScopeFeed extends NativeSnapshotProvider {
        PublishedBatchFeed batchFeed(SourceSettings settings);

        @Override default String changeProtocol() { return PublishedBatchFeed.PROTOCOL; }

        @Override default void validateChanges(SourceSettings settings) {
            validateSource(settings);
            settings.requireSingleChangeScope();
        }

        @Override default SourceAdapter openChanges(SourceSettings settings) throws Exception {
            validateChanges(settings);
            return new PublishedAppendSource(openSource(settings), settings.clusterId(), 1000, batchFeed(settings));
        }
    }

    /** Remote snapshots have a fixed position and no database session or row log. */
    interface RemoteSnapshot extends SourceAdapter {
        @Override SourcePosition position();
        @Override default boolean covers(SourcePosition captured, SourcePosition required) {
            return position().equals(captured) && position().equals(required);
        }
        @Override default boolean includes(SourcePosition position, String transactionId) { return false; }
        @Override default void requireSeparateDatabase(String driver, String url, String username, String password) {}
        @Override default void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
            validateFailover(captured, dependencies);
        }
        @Override default void close() {}
    }

    default String changeProtocol() { return null; }
    default void validateChanges(SourceSettings settings) {
        throw new IllegalArgumentException("NATIVE_SOURCE_CHANGES_UNSUPPORTED");
    }
    default SourceAdapter openChanges(SourceSettings settings) throws Exception {
        throw new UnsupportedOperationException("NATIVE_SOURCE_CHANGES_UNSUPPORTED");
    }
    default String sourceAdmissionError() { return null; }

    default CatalogEvidence catalogEvidence(ConnectorCapability.Role role) { return null; }

    /** Product paired with the declared role when building a native snapshot task. */
    default String peerProduct(ConnectorCapability.Role role) { return null; }

    /** Optional editor templates. The browser never executes them automatically. */
    record WorkspaceExample(LocalizedText label, String query) {
        public WorkspaceExample {
            if (label == null || query == null || query.isBlank() || query.length()>4096)
                throw new IllegalArgumentException("INVALID_WORKSPACE_EXAMPLE");
        }
    }
    default List<WorkspaceExample> workspaceExamples() { return List.of(); }

    default ConsoleHints consoleHints() { return null; }
    default ConsoleBrand consoleBrand() { return null; }
    default List<IntegerTargetOption> integerTargetOptions() { return List.of(); }

    /** Pure address and task validation; preflight methods are read-only. */
    void validateEndpoint(String endpoint);
    void validateSource(SourceSettings settings);
    void validateSink(SinkSettings settings);
    SourceAdapter openSource(SourceSettings settings) throws Exception;
    SinkAdapter openSink(SinkSettings settings, PublicationStore store) throws Exception;
    void validateTable(SinkSettings settings, TableSchema table);
    String checkTarget(SinkSettings settings, List<TableSchema> tables) throws Exception;
    String outputName(SinkSettings settings, TableSchema table);
    String columnType(TableSchema.Column column);

    String probe(Login login) throws Exception;
    List<CatalogItem> catalog(Login login, CatalogSelection selection) throws Exception;

    default Preview query(Login login, JsonNode request, int limit) throws Exception {
        throw new IllegalArgumentException("DATA_WORKSPACE_REQUEST_INVALID");
    }

    default boolean validObject(String name) { return false; }

    /** The host supplies a checked, scoped single SELECT with its row limit. */
    default Preview select(Login login, String boundedSql, int limit) throws Exception {
        throw new IllegalArgumentException("DATA_WORKSPACE_REQUEST_INVALID");
    }

    /** Driver used for the saved JDBC workspace, if this provider exposes one. */
    default String jdbcWorkspaceDriver() { return null; }

    default JdbcWorkspaceProvider.EditorDialect workspaceEditorDialect() { return null; }

    default JdbcWorkspaceProvider.CompletionProfile workspaceCompletionProfile() { return null; }

    /** Prepare the native extension on the host's already vetted workspace session. */
    default String prepareJdbc(Connection db) throws SQLException {
        throw new java.sql.SQLFeatureNotSupportedException("DATA_WORKSPACE_REQUEST_INVALID");
    }
}
