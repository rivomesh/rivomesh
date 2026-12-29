package io.github.rivomesh.api;

import io.github.rivomesh.cdc.PublicationStore;
import io.github.rivomesh.cdc.SinkAdapter;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

/** Opens a catalog-based snapshot with the product's native identity and read protocol. */
public interface CatalogSnapshotProvider extends CaptureProvider {
    @Override default Map<String,Factory> captureFactories() {
        var feed = PublishedAppendFeed.find(product());
        if (feed == null) return Map.of();
        return Map.of(PublishedAppendFeed.ROUTE, context -> {
            var input = context.settings();
            PublishedAppendFeed.validate(input.namespaces(), input.sourceTables());
            var login = input.login();
            var snapshot = open(input, context.journalNamespace());
            if (snapshot == null || !product().equals(snapshot.type()) || !snapshot.hasRelationalSnapshot()) {
                try (snapshot) { throw new IllegalStateException("CATALOG_SOURCE_ADAPTER_INVALID"); }
            }
            return feed.attach(snapshot, login.endpoint(), login.username(), login.credential(),
                    input.clusterId(), context.maxRows());
        });
    }

    String KIND = "CATALOG_SNAPSHOT";

    String product();

    /** JDBC driver and console catalog profile used by the host to open saved connections. */
    record ConnectionProfile(String jdbcDriver, String endpointPrefix, String browseProfile,
                             List<String> alternateEndpointPrefixes, boolean relationMetadata,
                             boolean httpWorkspace) {
        public ConnectionProfile {
            alternateEndpointPrefixes = alternateEndpointPrefixes == null ? List.of() : List.copyOf(alternateEndpointPrefixes);
        }

        public ConnectionProfile(String jdbcDriver, String endpointPrefix, String browseProfile) {
            this(jdbcDriver, endpointPrefix, browseProfile, List.of(), false, false);
        }

        public List<String> endpointPrefixes() {
            return java.util.stream.Stream.concat(java.util.stream.Stream.of(endpointPrefix), alternateEndpointPrefixes.stream()).toList();
        }

        public boolean matchesEndpoint(String endpoint) {
            return endpoint != null && endpointPrefixes().stream().anyMatch(endpoint::startsWith);
        }

        public void validateSourceEndpoint(String endpoint) {
            if (jdbcDriver != null) {
                if (!matchesEndpoint(endpoint)) throw new IllegalArgumentException("TARGET_URL_INVALID");
                return;
            }
            var address = java.net.URI.create(endpoint);
            if (!matchesEndpoint(endpoint) || address.getHost() == null || address.getRawUserInfo() != null
                    || address.getRawQuery() != null || address.getRawFragment() != null
                    || !("".equals(address.getRawPath()) || "/".equals(address.getRawPath())))
                throw new IllegalArgumentException("CATALOG_SOURCE_CONFIGURATION_INVALID");
        }
    }

    /** Browser and bounded SQL parsing rules for catalog connections. */
    record WorkspaceSyntax(String identifierStyle, String sourceTableTypePattern, String trailingResultFormat,
                           String settingsClause) {
        public String identifierQuote() {
            return "MYSQL".equals(identifierStyle) ? "`" : "\"";
        }
    }

    default ConnectionProfile connectionProfile() { return null; }

    default void validateSourceEndpoint(String endpoint) {
        var profile = connectionProfile();
        if (profile == null) throw new IllegalArgumentException("CATALOG_SNAPSHOT_CONNECTION_PROFILE_UNAVAILABLE");
        profile.validateSourceEndpoint(endpoint);
    }

    default WorkspaceSyntax workspaceSyntax() {
        var profile = connectionProfile();
        return profile != null && "jdbc:mysql://".equals(profile.endpointPrefix())
                ? new WorkspaceSyntax("MYSQL", null, null, null) : null;
    }

    /** Stable, product-neutral failures that the console can render without publishing driver messages. */
    final class WorkspaceFailure extends SQLException {
        public enum Code { SQL_WORKSPACE_RESPONSE_LIMIT, SQL_WORKSPACE_FORMAT_UNSUPPORTED }
        private final Code code;

        public WorkspaceFailure(Code code, Exception cause) {
            super(code.name(), "42000", cause);
            this.code = code;
        }

        public Code code() { return code; }
    }

    record CatalogSection(String field, String caption, List<String> columns) {
        public CatalogSection { columns = List.copyOf(columns); }
    }

    default List<CatalogSection> catalogSections() { return List.of(); }

    default boolean visibleObject(AnalyticalCatalog.Kind kind, String identifier) { return true; }

    default String connectionFailure(Exception failure) { return "CONNECTION_PROBE_FAILED"; }

    default NativeSnapshotProvider.ConsoleBrand consoleBrand() { return null; }

    default NativeSnapshotProvider.ConsoleHints consoleHints() { return null; }

    default NativeSnapshotProvider.CatalogEvidence catalogEvidence(ConnectorCapability.Role role) { return null; }

    default int spiVersion() {
        return ConnectorProtocol.SPI.version();
    }

    SourceAdapter open(NativeSnapshotProvider.SourceSettings settings, String journalNamespace) throws Exception;

    default String inspectSource(Connection connection) throws SQLException {
        throw new UnsupportedOperationException("CATALOG_SOURCE_INSPECTION_UNSUPPORTED");
    }

    default List<AnalyticalCatalog.Item> browse(NativeSnapshotProvider.Login login,
            NativeSnapshotProvider.CatalogSelection selection, AnalyticalCatalog.Kind kind,
            Map<String, String> options) throws Exception {
        throw new UnsupportedOperationException("CATALOG_BROWSE_UNSUPPORTED");
    }

    default AnalyticalCatalog.Relation relation(NativeSnapshotProvider.Login login,
            NativeSnapshotProvider.CatalogSelection selection, boolean postgresProjection) throws Exception {
        throw new UnsupportedOperationException("CATALOG_RELATION_UNSUPPORTED");
    }

    default String inspect(NativeSnapshotProvider.Login login) throws Exception {
        throw new UnsupportedOperationException("CATALOG_SOURCE_INSPECTION_UNSUPPORTED");
    }

    /** A native full-snapshot publisher using the host's publication store and JDBC retry policy. */
    interface Target extends CatalogSnapshotProvider {
        default String sinkChangeProtocol(){return null;}
        SinkAdapter openTarget(NativeSnapshotProvider.SinkSettings settings, PublicationStore store,
                               Predicate<SQLException> retryPolicy) throws Exception;

        String checkTarget(NativeSnapshotProvider.Login login) throws Exception;

        default void validateTask(TaskScope.Target scope) {}

        default String inspectTarget(Connection connection) throws SQLException {
            throw new UnsupportedOperationException("CATALOG_TARGET_INSPECTION_UNSUPPORTED");
        }

        default void validateNamespace(String namespace) {}
        default boolean internalObject(String name) { return false; }
        default String businessIdentifier(String name) { return name; }

        default String columnType(TableSchema.Column column) {
            throw new UnsupportedOperationException("CATALOG_TARGET_COLUMN_TYPE_UNSUPPORTED");
        }

        default List<String> tables(NativeSnapshotProvider.Login login, boolean hideInternal,
                                     String namespace, String after, int limit) throws Exception {
            throw new UnsupportedOperationException("CATALOG_TARGET_STRUCTURE_UNSUPPORTED");
        }

        default Map<String, Object> describe(NativeSnapshotProvider.Login login, String namespace,
                                             String table) throws Exception {
            throw new UnsupportedOperationException("CATALOG_TARGET_STRUCTURE_UNSUPPORTED");
        }
    }
}
