package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.function.Supplier;

/** Host-only routing adapter for persisted V1 message operations. */
public interface LegacyMessageTaskRoutes {
    List<LegacyMessageTaskRoutes> INSTALLED = ServiceLoader.load(LegacyMessageTaskRoutes.class)
            .stream().map(ServiceLoader.Provider::get).toList();

    record Host(NodeDirectory nodes, TaskControlPlane control, AccessControl.Principal actor) {
        Map<String, Object> query(TaskRequest request) throws Exception {
            return localIfUnrouted(request, nodes.routeOwnerQuery(request, actor));
        }

        Map<String, Object> localIfUnrouted(TaskRequest request, Map<String, Object> routed) throws Exception {
            return routed == null ? control.invoke(request, actor) : routed;
        }
    }

    @FunctionalInterface interface Route {
        Map<String, Object> invoke(Host host, JsonNode input, Supplier<String> requestId) throws Exception;
    }

    Route match(String method, String[] path);
    String auditAction(String method, String path);
    boolean publicCode(String code);
    void validateAction(String action, JsonNode input);
    void sessionCapabilities(NodeDirectory nodes, Map<String, Object> identity);
}
