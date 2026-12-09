package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JdbcAnalyticalProfile;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.function.Function;
import java.util.stream.Collectors;

/** Dispatches product checks while the host owns the JDBC session and transaction. */
public final class AnalyticalJdbcProfile {
    private static final Map<String, JdbcAnalyticalProfile> PROFILES = ServiceLoader.load(JdbcAnalyticalProfile.class)
            .stream().map(ServiceLoader.Provider::get)
            .collect(Collectors.toUnmodifiableMap(JdbcAnalyticalProfile::product, Function.identity()));

    private AnalyticalJdbcProfile() {}

    public static boolean supports(TargetProduct product) {
        return product.mppCatalog();
    }

    public static JdbcAnalyticalProfile require(String product) {
        var profile = PROFILES.get(product);
        if (profile == null) throw new IllegalStateException("ANALYTICAL_JDBC_PROVIDER_NOT_INSTALLED");
        return profile;
    }

    public static JdbcAnalyticalProfile.Coordinator mpp(String product) {
        if (!AnalyticalConnectionV1.uses(product, AnalyticalConnectionV1.Transport.PG_MPP)) throw new IllegalArgumentException("MPP_COORDINATOR_REQUIRED");
        if (!(PROFILES.get(product) instanceof JdbcAnalyticalProfile.Coordinator profile))
            throw new IllegalStateException("ANALYTICAL_JDBC_PROVIDER_NOT_INSTALLED");
        return profile;
    }

    public static String requireWritableCoordinator(Connection connection, String product) throws SQLException {
        return mpp(product).requireWritableCoordinator(connection);
    }

    public static void configureWriter(Connection connection, String product) throws SQLException {
        mpp(product).configureWriter(connection);
    }

    public static String verify(Connection connection, String product) throws SQLException {
        return require(product).verify(connection);
    }
}
