package io.github.rivomesh.platform;

import com.fasterxml.jackson.core.type.TypeReference;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.MessageConnectors;

import java.io.IOException;
import java.util.Map;
import java.util.Set;

/** The saved-connection adapter settings associated with existing relational product IDs. */
final class RelationalConnections {
    record Profile(String endpointPrefix, String sqlRoleStatus, boolean defaultSqlRole, boolean workspaceProbe,
                   boolean nativeCatalogOnly, boolean strictEndpoint, boolean snapshotRoleCheck, boolean requiresVendor,
                   String sourceVersionPattern, boolean requiresEndpointPolicy, ClusterCatalog clusterCatalog) {}

    record ClusterCatalog(String databasesSql, Set<String> hiddenDatabases, Set<String> hiddenSchemas,
                          String engineVersionPattern, boolean reportsTopology, String bindingUpgradeFrom,
                          String verification) {
        ClusterCatalog {
            hiddenDatabases = Set.copyOf(hiddenDatabases);
            hiddenSchemas = Set.copyOf(hiddenSchemas);
            if (databasesSql == null || databasesSql.isBlank() || hiddenSchemas.isEmpty() || engineVersionPattern == null)
                throw new IllegalArgumentException("RELATIONAL_CONNECTION_CATALOG_INVALID");
            java.util.regex.Pattern.compile(engineVersionPattern);
        }
    }

    static final Map<String, Profile> PROFILES = read();

    private RelationalConnections() {}

    static Profile profile(String product) {
        return product == null ? null : PROFILES.get(product);
    }

    static boolean clusterCatalog(String product) { return catalog(product) != null; }

    static ClusterCatalog catalog(String product) {
        var profile = profile(product);
        return profile == null ? null : profile.clusterCatalog();
    }

    static ClusterCatalog requireCatalog(String product) {
        var catalog = catalog(product);
        if (catalog == null) throw new IllegalArgumentException("SQL_WORKSPACE_INVALID");
        return catalog;
    }

    private static Map<String, Profile> read() {
        try (var resource = RelationalConnections.class.getResourceAsStream(
                "/META-INF/rivomesh/relational-connections-v1.json")) {
            if (resource == null) return Map.of();
            var profiles = Codec.JSON.readValue(resource, new TypeReference<Map<String, Profile>>() {});
            for (var entry : profiles.entrySet()) {
                if (!MessageConnectors.productId(entry.getKey()) || entry.getValue().endpointPrefix() == null
                        || !entry.getValue().endpointPrefix().startsWith("jdbc:"))
                    throw new IllegalStateException("RELATIONAL_CONNECTION_CATALOG_INVALID");
            }
            return Map.copyOf(profiles);
        } catch (IOException invalid) {
            throw new IllegalStateException("RELATIONAL_CONNECTION_CATALOG_INVALID", invalid);
        }
    }
}
