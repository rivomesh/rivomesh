package io.github.rivomesh.cdc;

import io.github.rivomesh.PostgresqlTargetProvider;
import io.github.rivomesh.api.JdbcTargetMaintenance;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

/** Native prerequisites for the managed hash-key relocation account. */
final class PostgresManagedRekeyProfile implements JdbcTargetMaintenance.ManagedRekeyProfile {
    static final PostgresManagedRekeyProfile INSTANCE = new PostgresManagedRekeyProfile();
    private static final Pattern DATABASE = Pattern.compile("/[A-Za-z_][A-Za-z0-9_]{0,62}");
    private static final Set<String> LOOPBACK = Set.of("127.0.0.1", "[::1]", "::1");
    private static final String JDBC_PREFIX = "jdbc:postgresql://";
    private static final String INVALID_ENDPOINT = "POSTGRES_REKEY_MAINTENANCE_ENDPOINT_INVALID";

    private PostgresManagedRekeyProfile() {}

    @Override public boolean supports(String sourceProduct, String journalProduct, String journalMode) {
        return "MYSQL".equals(sourceProduct) && PostgresqlTargetProvider.PRODUCT.equals(journalProduct)
                && "EXTERNAL".equals(journalMode);
    }

    @Override public String maintenanceUrl(String jdbcUrl) {
        if (!jdbcUrl.startsWith(JDBC_PREFIX) || jdbcUrl.getBytes(StandardCharsets.UTF_8).length > 1024)
            throw new IllegalArgumentException(INVALID_ENDPOINT);
        URI uri;
        try {
            uri = URI.create(jdbcUrl.substring("jdbc:".length()));
        } catch (IllegalArgumentException failure) {
            throw new IllegalArgumentException(INVALID_ENDPOINT);
        }
        String query = uri.getRawQuery();
        if (uri.getHost() == null || uri.getRawUserInfo() != null || uri.getRawFragment() != null
                || uri.getPort() == 0 || uri.getPort() > 65535 || uri.getRawPath() == null
                || !DATABASE.matcher(uri.getRawPath()).matches() || "/postgres".equals(uri.getRawPath()))
            throw new IllegalArgumentException(INVALID_ENDPOINT);
        if (!Objects.equals(query, "sslmode=verify-full")
                && !(LOOPBACK.contains(uri.getHost()) && Objects.equals(query, "sslmode=disable")))
            throw new IllegalArgumentException(INVALID_ENDPOINT);
        return JDBC_PREFIX + uri.getRawAuthority() + "/postgres?" + query;
    }
}
