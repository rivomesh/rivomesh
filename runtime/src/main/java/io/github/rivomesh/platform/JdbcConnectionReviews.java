package io.github.rivomesh.platform;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.JdbcConnectionReview;

import java.util.ServiceLoader;
import java.util.function.Predicate;

final class JdbcConnectionReviews {
    private static final java.util.List<JdbcConnectionReview> INSTALLED = ServiceLoader.load(JdbcConnectionReview.class)
            .stream().map(ServiceLoader.Provider::get)
            .peek(profile -> ConnectorProtocol.SPI.requireSupported(profile.spiVersion())).toList();

    private JdbcConnectionReviews() {}

    static JdbcConnectionReview find(String product) {
        return product == null ? null : select(profile -> profile.supports(product));
    }

    static JdbcConnectionReview workspace(String product) {
        var profile = find(product);
        return profile != null && profile.workspaceDatabasesSql() != null ? profile : null;
    }

    static JdbcConnectionReview forWorkspaceDriver(String driver) {
        return driver == null ? null : select(profile -> profile.matchesWorkspaceDriver(driver));
    }

    static JdbcConnectionReview forCatalog(String endpointPrefix) {
        return endpointPrefix == null ? null : select(profile -> profile.matchesCatalogPrefix(endpointPrefix));
    }

    private static JdbcConnectionReview select(Predicate<JdbcConnectionReview> matches) {
        JdbcConnectionReview result = null;
        for (var profile : INSTALLED) {
            if (!matches.test(profile)) continue;
            if (result != null) throw new IllegalStateException("JDBC_CONNECTION_REVIEW_AMBIGUOUS");
            result = profile;
        }
        return result;
    }
}
