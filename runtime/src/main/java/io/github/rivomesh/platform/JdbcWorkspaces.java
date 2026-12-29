package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import io.github.rivomesh.PgWorkspaceCatalog;
import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.JdbcWorkspaceProvider;
import io.github.rivomesh.cdc.CatalogSnapshots;
import io.github.rivomesh.cdc.JdbcTargets;
import io.github.rivomesh.cdc.MessageConnectors;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.stream.Collectors;
import java.util.stream.Stream;

final class JdbcWorkspaces {
    private record Legacy(String product, String logoPath, JdbcWorkspaceProvider.ConnectionProfile connection,
                          String sqlRoleStatus) {}

    private static final Map<String, Legacy> LEGACY = loadLegacy();
    private static final Map<String, JdbcWorkspaceProvider> PROVIDERS = ServiceLoader.load(JdbcWorkspaceProvider.class)
            .stream().map(ServiceLoader.Provider::get)
            .collect(Collectors.toUnmodifiableMap(JdbcWorkspaceProvider::product, provider -> provider));

    private JdbcWorkspaces() {}

    static boolean supports(String product) {
        return legacy(product) || CatalogSnapshots.jdbcWorkspaceProfile(product) || PROVIDERS.containsKey(product);
    }

    static boolean legacy(String product) { return product != null && LEGACY.containsKey(product); }

    static JdbcWorkspaceProvider.CompletionProfile completionProfile(String product) {
        try {
            var provider = find(product);
            var hints = provider == null ? null : provider.completionProfile();
            if (hints == null) {
                var snapshot = io.github.rivomesh.cdc.NativeSnapshots.find(product);
                if (snapshot != null) hints = snapshot.workspaceCompletionProfile();
            }
            return hints != null && hints.version() == 1 ? hints : SqlEditorProfiles.find(product).hints();
        } catch (RuntimeException | LinkageError invalid) {
            System.getLogger(JdbcWorkspaces.class.getName()).log(System.Logger.Level.WARNING,
                    "Ignoring unsupported workspace completion profile for {0}", product);
            return null;
        }
    }

    static JdbcWorkspaceProvider.EditorDialect editorDialect(String product) {
        var provider = find(product);
        var dialect = provider == null ? null : provider.editorDialect();
        if (dialect != null) return dialect;
        var review = JdbcConnectionReviews.workspace(product);
        if (review != null && review.editorDialect() != null) return review.editorDialect();
        var snapshot = io.github.rivomesh.cdc.NativeSnapshots.find(product);
        dialect = snapshot == null ? null : snapshot.workspaceEditorDialect();
        return dialect != null ? dialect : SqlEditorProfiles.find(product).dialect();
    }

    static List<String> products() {
        return Stream.concat(LEGACY.keySet().stream(), PROVIDERS.values().stream()
                        .filter(provider -> provider.jdbcConnectionProfile() != null).map(JdbcWorkspaceProvider::product))
                .distinct().sorted().toList();
    }

    static JdbcWorkspaceProvider.ConnectionProfile profile(String product) {
        var provider = find(product);
        if (provider != null && provider.jdbcConnectionProfile() != null) return provider.jdbcConnectionProfile();
        var legacy = product == null ? null : LEGACY.get(product);
        return legacy == null ? null : legacy.connection();
    }

    static JdbcWorkspaceProvider.CatalogDialect catalogDialect(String product) {
        var provider = find(product);
        var dialect = provider == null ? null : provider.catalogDialect();
        return dialect != null ? dialect : pgProtocol(product) ? PgWorkspaceCatalog.INSTANCE : null;
    }

    static boolean pgProtocol(String product) {
        var provider = find(product);
        var profile = provider == null ? null : provider.jdbcConnectionProfile();
        return profile != null && profile.catalogProtocol() == JdbcWorkspaceProvider.CatalogProtocol.PG;
    }

    static boolean compatiblePg(String product) {
        var profile = profile(product);
        return profile != null && profile.catalogProtocol() == JdbcWorkspaceProvider.CatalogProtocol.COMPATIBLE_PG;
    }

    static boolean boundCatalog(String product) {
        var profile = profile(product);
        return profile != null && profile.catalogProtocol() == JdbcWorkspaceProvider.CatalogProtocol.BOUND;
    }

    static String sqlRoleStatus(String product) {
        var provider = find(product);
        var installed = provider == null ? null : provider.sqlRoleStatus();
        if (installed != null) return installed.name();
        var legacy = LEGACY.get(product);
        return legacy == null ? null : legacy.sqlRoleStatus();
    }

    static boolean reviewedTransactions(String product) {
        var provider = find(product);
        var profile = provider == null ? null : provider.jdbcConnectionProfile();
        return profile != null && profile.reviewedTransactions();
    }

    static Map<String, String> brand(String product) {
        var profile = profile(product);
        if (profile == null) return Map.of();
        var view = new LinkedHashMap<String, String>();
        view.put("name", profile.name());
        view.put("website", profile.website());
        var jdbc = JdbcTargets.find(product);
        if (jdbc != null && jdbc.logoUrl() != null) view.put("logo", jdbc.logoUrl());
        return Map.copyOf(view);
    }

    static MessageConnectors.Logo legacyLogoAt(String path) {
        for (var legacy : LEGACY.values()) {
            if (!path.equals(legacy.logoPath())) continue;
            var jdbc = JdbcTargets.find(legacy.product());
            return jdbc == null ? null : jdbc.logo();
        }
        return null;
    }

    private static Map<String, Legacy> loadLegacy() {
        try (var resource = JdbcWorkspaces.class.getResourceAsStream("/META-INF/rivomesh/jdbc-workspace-v1.json")) {
            if (resource == null) throw new IllegalStateException("JDBC_WORKSPACE_V1_CATALOG_MISSING");
            var profiles = new LinkedHashMap<String, Legacy>();
            for (var legacy : Model.JSON.readValue(resource, Legacy[].class)) {
                if (!MessageConnectors.productId(legacy.product()) || legacy.connection() == null
                        || legacy.logoPath() == null || !legacy.logoPath().matches("/brand/connections/[a-z0-9-]{1,64}[.](svg|png)")
                        || profiles.putIfAbsent(legacy.product(), legacy) != null)
                    throw new IllegalStateException("JDBC_WORKSPACE_V1_CATALOG_INVALID");
            }
            return Map.copyOf(profiles);
        } catch (IOException failure) {
            throw new IllegalStateException("JDBC_WORKSPACE_V1_CATALOG_INVALID", failure);
        }
    }

    static JdbcWorkspaceProvider find(String product) {
        var provider = product == null ? null : PROVIDERS.get(product);
        if (provider != null) ConnectorProtocol.SPI.requireSupported(provider.spiVersion());
        return provider;
    }

    static JdbcWorkspaceProvider.BoundRead boundRead(String product) {
        var provider = find(product);
        return provider == null ? null : provider.boundRead();
    }

    static boolean nativeBrowse(String product) {
        var provider = find(product);
        return provider != null && provider.catalogBrowser() != null;
    }

    static String inspect(String product, java.sql.Connection connection) throws java.sql.SQLException {
        try {
            return require(product).inspect(connection);
        } catch (io.github.rivomesh.api.AnalyticalCatalog.Conflict failure) {
            throw new TaskService.Conflict(failure.getMessage());
        }
    }

    static JdbcWorkspaceProvider require(String product) {
        var provider = find(product);
        if (provider == null) throw new IllegalStateException("JDBC_WORKSPACE_PROVIDER_NOT_INSTALLED");
        return provider;
    }
}
