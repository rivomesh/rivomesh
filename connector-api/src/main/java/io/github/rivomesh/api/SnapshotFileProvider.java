package io.github.rivomesh.api;

import io.github.rivomesh.cdc.PublicationStore;
import io.github.rivomesh.cdc.SinkAdapter;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.util.List;
import java.util.Map;
import java.util.Set;

/** Full snapshots on a mounted file dataset. Journal and execution leases belong to the host. */
public interface SnapshotFileProvider {
    String KIND = "FILE_SNAPSHOT";

    enum Role { SOURCE, SINK }
    enum ProjectionKind { RELATIONAL_COLUMNS, DOCUMENT_COLUMNS }

    /** The execution node only forwards the declared mount-root environment variable. */
    record Profile(String product, String name, String id, String namespace, String environment,
                   String endpointExample, String logoResource) {}

    record CatalogEvidence(String note, String noteZh, List<ConnectorCapability.Profile> profiles) {
        public CatalogEvidence { profiles = List.copyOf(profiles); }
    }

    record SourceSettings(String endpoint, String clusterId, List<String> files, boolean sameFormat) {
        public SourceSettings(String endpoint,String clusterId,List<String> files) {
            this(endpoint,clusterId,files,false);
        }
        public SourceSettings { files = List.copyOf(files); }
    }

    record SinkSettings(String endpoint, String subscriptionId, String fingerprint, Map<String, String> mappings) {
        public SinkSettings { mappings = Map.copyOf(mappings); }
    }

    /** Values are preview strings, with a Java null for a file-format NULL. */
    record Preview(List<String> columns, List<List<String>> rows) {}

    /** Optional metadata only. Never include mount paths, statistics containing values or credentials. */
    interface Inspector {
        record Field(String name, String type) {}
        record Description(String version, long bytes, Long rowGroups, List<Field> fields) {
            public Description { fields = List.copyOf(fields); }
        }
        Description describe(String endpoint, String file) throws Exception;
    }

    default int spiVersion() { return ConnectorProtocol.SPI.version(); }
    Profile profile();

    /** One logical schema can be built from multiple complete source manifests. */
    default boolean supportsMergedSnapshot() { return false; }

    /** Declares released native acceptance for a specific role. */
    default boolean verified(Role role) { return false; }

    default CatalogEvidence catalogEvidence(Role role) { return null; }

    /**
     * Declares full-snapshot pairings by the role of this file connector. SOURCE lists JDBC destination
     * product IDs, and SINK lists database source product IDs. Null selects the V1 pairings.
     * An empty set disables this role's pairings.
     */
    default Set<String> snapshotPeers(Role fileRole) { return null; }

    default NativeSnapshotProvider.ConsoleHints consoleHints() { return null; }

    /** Pure endpoint and task option validation. */
    void validateConnection(String endpoint);
    void validateSource(SourceSettings settings);
    void validateSink(SinkSettings settings);

    default void validateLegacySourceTask(TaskScope.Source scope) {
        throw new UnsupportedOperationException("SNAPSHOT_FILE_LEGACY_SOURCE_UNSUPPORTED");
    }

    default void validateLegacyTargetTask(TaskScope.Target scope) {
        throw new UnsupportedOperationException("SNAPSHOT_FILE_LEGACY_TARGET_UNSUPPORTED");
    }

    /** Read-only readiness checks and single-file preview. Object names omit the extension. */
    String probe(String endpoint, Role role) throws Exception;
    List<String> list(String endpoint) throws Exception;
    Preview preview(String endpoint, String file, int maxRows) throws Exception;

    /**
     * The preferred executor for read-only previews of a shared dataset, or null for explicit routing.
     * An opt-in provider must verify the persisted dataset identity on every executor before returning data.
     */
    default String preferredPreviewNode(String endpoint) { return null; }

    /** Opt in to the host's constrained SELECT parser for a single local file. */
    default boolean supportsScopedSelect() { return false; }
    default boolean selectableFile(String file) { return false; }

    /** Execute an already checked, bounded SELECT against only the selected file. */
    default Preview select(String endpoint, String file, String boundedStatement, int maxRows) throws Exception {
        throw new UnsupportedOperationException("SNAPSHOT_FILE_WORKSPACE_SELECT_REQUIRED");
    }

    default ProjectionKind projectionKind(TableSchema table) { return ProjectionKind.RELATIONAL_COLUMNS; }

    default String sourceObjectKind() { return "FILE SNAPSHOT"; }

    String outputName(SinkSettings settings, TableSchema table);
    void validateTable(SinkSettings settings, TableSchema table);

    SourceAdapter openSource(SourceSettings settings) throws Exception;
    SinkAdapter openSink(SinkSettings settings, PublicationStore store) throws Exception;
}
