package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.JdbcSqlTarget;
import io.github.rivomesh.api.JdbcVendorProfile;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;

/** Resolves the native connection policy for an established JDBC engine. */
public final class JdbcVendorProfiles {
    private static final class Installed {
        private static final Map<String, JdbcVendorProfile> PROFILES = load();
    }

    private static final class Compatibility {
        private static final Set<String> PRODUCTS = loadLegacy();
    }

    private JdbcVendorProfiles() {}

    public static JdbcVendorProfile find(String product) {
        return product == null ? null : Installed.PROFILES.get(product);
    }

    public static boolean legacy(String product) {
        return product != null && Compatibility.PRODUCTS.contains(product);
    }

    public static JdbcVendorProfile require(String product) {
        var profile = find(product);
        if (profile == null) throw new IllegalArgumentException("JDBC_VENDOR_PROFILE_NOT_INSTALLED");
        return profile;
    }

    private static Set<String> loadLegacy() {
        try (var resource = JdbcVendorProfiles.class.getResourceAsStream("/META-INF/rivomesh/jdbc-vendor-v1.json")) {
            if (resource == null) return Set.of();
            var products = Set.of(Codec.JSON.readValue(resource, String[].class));
            if (products.stream().anyMatch(product -> !MessageConnectors.productId(product)))
                throw new IllegalStateException("JDBC_VENDOR_COMPATIBILITY_INVALID");
            return products;
        } catch (IOException | IllegalArgumentException invalid) {
            throw new IllegalStateException("JDBC_VENDOR_COMPATIBILITY_INVALID", invalid);
        }
    }

    public static boolean authenticationRejected(String product, SQLException failure) {
        var vendor = find(product);
        return vendor != null && vendor.authenticationRejected(failure);
    }

    public static JdbcVendorProfile.DiagnosticAddressReader diagnosticAddressReader(String url) {
        return Installed.PROFILES.values().stream().filter(profile -> url.startsWith(profile.endpointPrefix()))
                .map(JdbcVendorProfile::diagnosticAddressReader).filter(java.util.Objects::nonNull).findFirst().orElse(null);
    }

    public static String targetErrorCode(SQLException failure) {
        for (var profile : Installed.PROFILES.values()) {
            String code = profile.targetErrorCode(failure);
            if (code != null) return code;
        }
        return null;
    }

    public static JdbcSqlTarget sqlTarget(String product) {
        var profile = find(product);
        return profile == null ? null : profile.sqlTarget();
    }

    public static JdbcSqlTarget sqlTarget(Connection connection) throws SQLException {
        JdbcSqlTarget match = null;
        for (var profile : Installed.PROFILES.values()) {
            var target = profile.sqlTarget();
            if (target == null || !target.matches(connection)) continue;
            if (match != null) throw new IllegalStateException("JDBC_TARGET_DIALECT_AMBIGUOUS");
            match = target;
        }
        return match;
    }

    public static JdbcVendorProfile.PgTarget pgTarget(String product) {
        var profile = find(product);
        return profile == null ? null : profile.pgTarget();
    }

    static boolean readsCivilDateLocally(String product) {
        var target = pgTarget(product);
        return target != null && target.readsCivilDateLocally();
    }

    public static boolean allowsLegacyBaseline(String product) {
        var target = pgTarget(product);
        return target != null && target.acceptsLegacyBaseline();
    }

    public static boolean acceptsSource(String product, String source) {
        var vendor = find(product);
        return vendor != null && vendor.legacySourceProducts().contains(source);
    }

    private static Map<String, JdbcVendorProfile> load() {
        var profiles = new HashMap<String, JdbcVendorProfile>();
        for (var profile : ServiceLoader.load(JdbcVendorProfile.class)) {
            ConnectorProtocol.SPI.requireSupported(profile.spiVersion());
            if (!MessageConnectors.productId(profile.product()) || profile.driver() == null || profile.driver().isBlank()
                    || profile.endpointPrefix() == null || !profile.endpointPrefix().startsWith("jdbc:")
                    || profiles.putIfAbsent(profile.product(), profile) != null)
                throw new IllegalStateException("JDBC_VENDOR_PROFILE_INVALID");
        }
        return Map.copyOf(profiles);
    }
}
