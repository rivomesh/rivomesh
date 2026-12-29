package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.Model;
import io.github.rivomesh.api.AnalyticalCatalog;
import io.github.rivomesh.api.NativeSnapshotProvider.CatalogSelection;
import io.github.rivomesh.api.NativeSnapshotProvider.Login;
import io.github.rivomesh.cdc.NativeSnapshots;
import io.github.rivomesh.cdc.DataWorkspaces;
import io.github.rivomesh.cdc.DatabaseSources;
import io.github.rivomesh.cdc.StatefulTargets;

import java.sql.SQLException;
import java.util.List;

/** Read-only native queries using a saved connection's endpoint and selected credential role. */
final class NativeDataWorkspace {
    private NativeDataWorkspace() {}

    static boolean supports(String product) { return StatefulTargets.known(product)
                || StatefulTargets.external(product) && DataWorkspaces.find(product) != null || MountedFileWorkspace.supports(product)
                || NativeSnapshotWorkspace.usesDataWorkspace(product) || externalSource(product); }

    static boolean externalSource(String product) {
        return DatabaseSources.externalNative(product) && DataWorkspaces.find(product) != null;
    }

    static void validateEndpoint(String product, String endpoint) {
        try {
            DataWorkspaces.require(product).validateEndpoint(endpoint);
        } catch (IllegalStateException unavailable) {
            throw new TaskService.Conflict(unavailable.getMessage());
        } catch (RuntimeException invalid) {
            throw new IllegalArgumentException("CONNECTION_ENDPOINT_INVALID");
        }
    }

    static String probe(ConnectionRegistry.Definition definition) {
        try {
            return DataWorkspaces.require(definition.product()).probe(login(definition));
        } catch (Exception failure) {
            return connectionCode(definition.product(), failure);
        }
    }

    static NativeSqlWorkspace.Tabular execute(ConnectionRegistry.Definition definition, String input, int limit) throws SQLException {
        if (MountedFileWorkspace.supports(definition.product())) return MountedFileWorkspace.execute(definition, input, limit);
        if (NativeSnapshotWorkspace.usesDataWorkspace(definition.product()))
            return NativeSnapshotWorkspace.execute(definition, input, limit);
        try {
            JsonNode request = Model.JSON.reader().with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .readTree(input);
            if (request == null || !request.isObject()) throw invalid();
            var preview = DataWorkspaces.require(definition.product()).queryScoped(login(definition), request, limit, WorkspaceReadAccess.surfaces(definition));
            return new NativeSqlWorkspace.Tabular(preview.columns(), preview.rows(), null, preview.truncated());
        } catch (SecurityException denied) {
            throw denied;
        } catch (com.fasterxml.jackson.core.JsonProcessingException invalid) {
            throw invalid();
        } catch (IllegalArgumentException invalid) {
            throw invalid();
        } catch (Exception failure) {
            if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
            String code = connectionCode(definition.product(), failure);
            throw new TaskService.Conflict("CONNECTION_PROBE_FAILED".equals(code) ? "DATA_WORKSPACE_QUERY_FAILED" : code);
        }
    }

    static List<ConnectionExplorer.Item> collectionCatalog(ConnectionRegistry.Definition definition,
            ConnectionExplorer.BrowseSelection scope) {
        try {
            var selection = new CatalogSelection(scope.catalog(), scope.schema(), scope.table(), scope.after(), scope.limit());
            return DataWorkspaces.require(definition.product()).catalog(login(definition), selection).stream()
                    .map(item -> new ConnectionExplorer.Item(item.name(), item.type(), item.position())).toList();
        } catch (Exception failure) {
            String code = connectionCode(definition.product(), failure);
            throw new TaskService.Conflict("CONNECTION_PROBE_FAILED".equals(code) ? "CONNECTION_EXPLORER_QUERY_FAILED" : code);
        }
    }

    private static Login login(ConnectionRegistry.Definition definition) {
        return NativeSnapshots.login(definition.endpoint(), definition.username(), definition.credential());
    }

    private static String connectionCode(String product, Throwable failure) {
        var provider = DataWorkspaces.find(product);
        for (var error = failure; error != null; error = error.getCause()) {
            if (error instanceof IllegalStateException && "DATA_WORKSPACE_PROVIDER_NOT_INSTALLED".equals(error.getMessage()))
                return error.getMessage();
            if (error instanceof TaskService.Conflict conflict) return conflict.getMessage();
            if (error instanceof AnalyticalCatalog.Conflict conflict) return conflict.getMessage();
            if (provider != null) {
                String code = provider.failureCode(error);
                if (code != null) return code;
            }
            if (error instanceof java.util.concurrent.TimeoutException
                    || error instanceof java.net.http.HttpTimeoutException) return "CONNECTION_TIMEOUT";
            if (error instanceof java.net.ConnectException) return "CONNECTION_NETWORK_UNAVAILABLE";
        }
        return "CONNECTION_PROBE_FAILED";
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("DATA_WORKSPACE_REQUEST_INVALID");
    }
}
