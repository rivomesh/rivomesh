package io.github.rivomesh.platform;

import io.github.rivomesh.api.JdbcRelationProvider;
import io.github.rivomesh.api.JdbcWorkspaceProvider;

import java.util.ServiceLoader;

final class JdbcRelationProviders {
    private static final class Installed {
        private static final java.util.List<JdbcRelationProvider> PROVIDERS =
                ServiceLoader.load(JdbcRelationProvider.class).stream().map(ServiceLoader.Provider::get).toList();
    }

    private JdbcRelationProviders() {}

    static JdbcWorkspaceProvider.RelationReader reader(String product, boolean standalone) {
        var selected = find(product);
        return selected == null ? null : selected.reader(product, standalone
                ? JdbcRelationProvider.Topology.STANDALONE : JdbcRelationProvider.Topology.DEFAULT);
    }

    static String catalogCapability(String product) {
        var provider = find(product);
        return provider == null ? null : provider.catalogCapability(product);
    }

    static JdbcWorkspaceProvider.CatalogQuery distributedCatalog(
            String product, JdbcWorkspaceProvider.ObjectKind kind, String schema, String table) {
        var provider = find(product);
        return provider == null ? null : provider.distributedCatalog(product, kind, schema, table);
    }

    private static JdbcRelationProvider find(String product) {
        if (product == null) return null;
        var profile = JdbcWorkspaces.profile(product);
        var protocol = profile == null ? null : profile.catalogProtocol();
        JdbcRelationProvider fallback = null;
        JdbcRelationProvider selected = null;
        for (var provider : Installed.PROVIDERS) {
            if (provider.products().contains(product)) {
                if (selected != null) throw new IllegalStateException("JDBC_RELATION_PROVIDER_AMBIGUOUS");
                selected = provider;
            } else if (protocol != null && protocol == provider.fallbackProtocol()) {
                if (fallback != null) throw new IllegalStateException("JDBC_RELATION_PROVIDER_AMBIGUOUS");
                fallback = provider;
            }
        }
        return selected == null ? fallback : selected;
    }
}
