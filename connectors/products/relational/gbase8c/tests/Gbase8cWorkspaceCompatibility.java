package io.github.rivomesh.platform;

import java.util.LinkedHashMap;
import java.util.Map;

public final class Gbase8cWorkspaceCompatibility {
    private Gbase8cWorkspaceCompatibility() {}

    public static Map<String, Object> observe(String endpoint, String password) throws Exception {
        var definition = new ConnectionRegistry.Definition("fixture", "revision", "Gbase8c fixture",
                "GBASE_8C", endpoint, "rivomesh_writer", password, null, null, null);
        var results = new LinkedHashMap<String, Object>();
        var workspace = new NativeSqlWorkspace();
        results.put("databases", workspace.databases(definition));
        results.put("query", workspace.execute(definition, null, "SELECT count(*) FROM migration_source.orders", 5).results());
        var explorer = new ConnectionExplorer();
        var page = explorer.catalog(definition, "fixture",
                new ConnectionExplorer.BrowseSelection("postgres", "migration_source", "orders", null, 10));
        results.put("columns", page.items());
        results.put("capability", ConnectionExplorer.capability("GBASE_8C"));
        return results;
    }
}
