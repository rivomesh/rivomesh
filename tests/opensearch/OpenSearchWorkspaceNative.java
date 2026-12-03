package io.github.rivomesh;

import io.github.rivomesh.api.NativeSnapshotProvider;
import io.github.rivomesh.api.NativeSnapshotProvider.CatalogSelection;
import io.github.rivomesh.api.NativeSnapshotProvider.Login;
import io.github.rivomesh.cdc.Codec;

import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;

final class OpenSearchWorkspaceNative {
    public static void main(String[] args) throws Exception {
        var provider = ServiceLoader.load(NativeSnapshotProvider.class).stream().map(ServiceLoader.Provider::get)
                .filter(candidate -> "OPENSEARCH".equals(candidate.profile().product())).findFirst().orElseThrow();
        var login = new Login(args[0], null, null, null);
        String index = args[1];
        if (!"2.19.3".equals(provider.probe(login))) throw new AssertionError("native profile changed");
        var roots = provider.catalog(login, new CatalogSelection(null, null, null, null, 10));
        if (roots.size() != 1 || !"indices".equals(roots.getFirst().name()))
            throw new AssertionError("missing index catalog");
        var objects = provider.catalog(login, new CatalogSelection("indices", null, null, null, 100));
        if (objects.stream().noneMatch(item -> index.equals(item.name()) && "TABLE".equals(item.kind()))
                || objects.stream().anyMatch(item -> item.name().startsWith("rivo-os-")))
            throw new AssertionError("incorrect native catalog scope");

        try {
            provider.catalog(login, new CatalogSelection("wrong", null, null, null, 10));
            throw new AssertionError("invalid catalog accepted");
        } catch (IllegalArgumentException invalid) {
            if (!"CONNECTION_EXPLORER_SELECTION_INVALID".equals(invalid.getMessage())) throw invalid;
        }

        var indexed = Codec.JSON.valueToTree(Map.of("operation", "search", "index", index));
        var preview = provider.query(login, indexed, 2);
        if (preview.rows().size() != 2 || !preview.truncated() || !preview.columns().equals(List.of("_id", "_source")))
            throw new AssertionError("bounded JSON workspace failed");
        var malformed = Codec.JSON.valueToTree(Map.of("operation", "search", "index", index, "extra", true));
        try {
            provider.query(login, malformed, 2);
            throw new AssertionError("unsupported query option accepted");
        } catch (IllegalArgumentException invalid) {
            if (!"DATA_WORKSPACE_REQUEST_INVALID".equals(invalid.getMessage())) throw invalid;
        }
        var sql = provider.select(login, "SELECT title FROM " + index + " LIMIT 2", 2);
        if (!sql.columns().equals(List.of("title")) || sql.rows().size() != 2
                || sql.rows().stream().anyMatch(row -> !List.of("中文 \" title").equals(row)))
            throw new AssertionError("bounded SQL workspace failed");
        System.out.println("OPENSEARCH_PROVIDER_NATIVE_WORKSPACE_VERIFIED");
    }
}
