package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import io.github.rivomesh.cdc.SourceDdlRecovery;
import io.github.rivomesh.cdc.SourceSchemaWorkflows;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

/** Installed aliases for the established task repair endpoints and their audit operation names. */
final class SourceDdlRoutes {
    enum Mode { TRANSACTION, PROVIDER, DECODED }

    record Route(String path, String approvalSegment, String review, String action, String invalidRequest,
                 Mode mode, String planProperty, String errorPrefix, boolean receipt) {
        String audit(String operation) {
            return "POST_" + ("review".equals(operation) ? review : action);
        }

        void validateApproval(String digest, String requestId) {
            if (providerOwned()) SourceDdlRecovery.validateApproval(action, digest, requestId);
            else SourceSchemaWorkflows.forAction(action).validateApproval(digest, requestId);
        }

        boolean providerOwned() { return mode == Mode.PROVIDER; }

        boolean publicError(String code) {
            return code != null && code.startsWith(errorPrefix + "_") && code.matches("[A-Z0-9_]+");
        }
    }

    private static final Map<String, Route> INSTALLED = load();

    private SourceDdlRoutes() {}

    static Route find(String path, String operation) {
        var route = INSTALLED.get(path);
        return route != null && ("review".equals(operation) || route.approvalSegment().equals(operation)) ? route : null;
    }

    static Route forAction(String action) {
        return INSTALLED.values().stream().filter(route -> route.action().equals(action)).findFirst().orElse(null);
    }

    static Route forReview(String review) {
        return INSTALLED.values().stream().filter(route -> route.review().equals(review)).findFirst().orElse(null);
    }

    static boolean planProperty(String property) {
        return INSTALLED.values().stream().anyMatch(route -> route.planProperty().equals(property));
    }

    static boolean publicError(String code) {
        return INSTALLED.values().stream().anyMatch(route -> route.publicError(code));
    }

    static boolean receiptAction(String action) {
        var route = forAction(action);
        return route != null && route.receipt();
    }

    static String audit(String method, String path) {
        if (!"POST".equals(method)) return null;
        String[] parts = path.split("/", -1);
        if (parts.length != 6 || !"api".equals(parts[1]) || !"tasks".equals(parts[2])
                || !parts[3].matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")) return null;
        var route = find(parts[4], parts[5]);
        return route == null ? null : route.audit(parts[5]);
    }

    private static Map<String, Route> load() {
        try (var input = SourceDdlRoutes.class.getResourceAsStream("/META-INF/rivomesh/source-ddl-routes-v1.json")) {
            if (input == null) return Map.of();
            var routes = new HashMap<String, Route>();
            var reviews = new java.util.HashSet<String>();
            var actions = new java.util.HashSet<String>();
            var properties = new java.util.HashSet<String>();
            for (var route : Model.JSON.readValue(input, Route[].class)) {
                if (!route.path().matches("[a-z][a-z0-9-]{0,63}")
                        || !route.approvalSegment().matches("[a-z][a-z0-9-]{0,63}")
                        || "review".equals(route.approvalSegment())
                        || !route.review().matches("[A-Z][A-Z0-9_]{1,127}")
                        || !route.action().matches("[A-Z][A-Z0-9_]{1,127}")
                        || !route.invalidRequest().matches("[A-Z][A-Z0-9_]{1,127}")
                        || route.mode() == null || !route.planProperty().matches("[a-z][A-Za-z0-9]{1,63}PlanHash")
                        || !route.errorPrefix().matches("[A-Z][A-Z0-9_]{1,127}")
                        || !reviews.add(route.review()) || !actions.add(route.action()) || !properties.add(route.planProperty())
                        || routes.putIfAbsent(route.path(), route) != null)
                    throw new IllegalStateException("SOURCE_DDL_ROUTE_INVALID");
            }
            return Map.copyOf(routes);
        } catch (IOException failure) {
            throw new IllegalStateException("SOURCE_DDL_ROUTE_INVALID", failure);
        }
    }
}
