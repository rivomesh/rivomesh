package io.github.rivomesh.api;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.cdc.PublicationStore;
import io.github.rivomesh.cdc.SinkAdapter;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Native snapshots with product-specific identities and a host-owned journal. */
public interface NativeSnapshotProvider {
    String KIND = "NATIVE_SNAPSHOT";

    enum Workspace { QUERY, SELECT, JDBC }

    record Profile(String product, String id, String errorPrefix, String objectKind, Workspace workspace) {}

    /** Preserve the executor's JDBC driver selection and connection policy. */
    @FunctionalInterface
    interface JdbcAccess {
        Connection open(String driver, String url, String user, String password, Map<String, String> options) throws SQLException;
    }

    record Login(String endpoint, String username, String credential, JdbcAccess jdbc) {
        @Override public String toString() { return "Native snapshot login"; }
    }

    record SourceSettings(Login login, String clusterId, String expectedVersion, List<String> namespaces,
                          Map<String, List<String>> sourceTables) {
        public SourceSettings {
            namespaces = List.copyOf(namespaces);
            var selected = new LinkedHashMap<String, List<String>>();
            sourceTables.forEach((namespace, tables) -> selected.put(namespace, List.copyOf(tables)));
            sourceTables = Map.copyOf(selected);
        }
    }

    record SinkSettings(Login login, String subscriptionId, String fingerprint, String metadataNamespace,
                        Map<String, String> mappings, Map<String, String> options) {
        public SinkSettings {
            mappings = Map.copyOf(mappings);
            options = Map.copyOf(options);
        }
    }

    record CatalogSelection(String catalog, String schema, String table, String after, int limit) {}
    record CatalogItem(String name, String kind, Integer ordinal) {}
    record Preview(List<String> columns, List<List<String>> rows, boolean truncated) {}

    default int spiVersion() { return ConnectorProtocol.SPI.version(); }
    Profile profile();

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

    /** Prepare the native extension on the host's already vetted workspace session. */
    default String prepareJdbc(Connection db) throws SQLException {
        throw new java.sql.SQLFeatureNotSupportedException("DATA_WORKSPACE_REQUEST_INVALID");
    }
}
