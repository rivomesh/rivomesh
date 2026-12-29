package io.github.rivomesh.api;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.NativeSnapshotProvider.CatalogSelection;
import io.github.rivomesh.api.NativeSnapshotProvider.Login;

import java.util.List;
import java.util.Map;
import java.util.Set;

/** Read-only JSON workspace and optional catalog for a native data connection. */
public interface DataWorkspaceProvider {
    record ConsoleProfile(String name, String category, String logoResource, String peer,
                          boolean sourceChanges, String targetNamespacePattern,
                          NativeSnapshotProvider.ConsoleHints hints) {}

    default ConsoleProfile consoleProfile() { return null; }

    default NativeSnapshotProvider.CatalogEvidence catalogEvidence(ConnectorCapability.Role role) { return null; }

    record Preview(List<String> columns, List<List<String>> rows, boolean truncated) {}

    /** Additional read surfaces require explicit opt-in on this connection revision. */
    enum ReadSurface { COLLECTION_VALUES_V1, INSTANCE_METRICS_V1, LOGICAL_DATABASES_V1, DOCUMENT_INDEXES_V1, DOCUMENT_GROUPS_V1, SLOW_LOG_V1 }

    default Set<ReadSurface> readSurfaces() { return Set.of(); }

    default Preview queryScoped(Login login, JsonNode input, int limit, Set<ReadSurface> enabled) throws Exception {
        return query(login, input, limit);
    }

    String product();
    void validateEndpoint(String endpoint);
    String probe(Login login) throws Exception;
    Preview query(Login login, JsonNode input, int limit) throws Exception;

    static String requiredText(JsonNode request, String field) {
        String value = request.path(field).textValue();
        if (value == null || value.isEmpty() || value.length() > 512 || value.chars().anyMatch(Character::isISOControl))
            throw invalidRequest();
        return value;
    }

    static void allowFields(JsonNode request, String... allowed) {
        var names = Set.of(allowed);
        var fields = request.fieldNames();
        while (fields.hasNext()) if (!names.contains(fields.next())) throw invalidRequest();
    }

    static IllegalArgumentException invalidRequest() {
        return new IllegalArgumentException("DATA_WORKSPACE_REQUEST_INVALID");
    }

    default String failureCode(Throwable failure) { return null; }

    default List<AnalyticalCatalog.Item> catalog(Login login, CatalogSelection selection) throws Exception {
        throw new UnsupportedOperationException("DATA_WORKSPACE_CATALOG_UNSUPPORTED");
    }

    default List<String> tables(Login login, String namespace, List<String> selected,
                                String excluded, String after, int limit) {
        throw new UnsupportedOperationException("DATA_WORKSPACE_STRUCTURE_UNSUPPORTED");
    }

    default Map<String, Object> describe(Login login, String namespace, String table, String excluded) {
        throw new UnsupportedOperationException("DATA_WORKSPACE_STRUCTURE_UNSUPPORTED");
    }
}
