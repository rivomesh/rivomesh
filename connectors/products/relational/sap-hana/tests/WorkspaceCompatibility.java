package io.github.rivomesh.platform;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Exercises the same saved connection catalog and SQL entry points before and after migration. */
public final class WorkspaceCompatibility {
    private WorkspaceCompatibility() {}

    public static Map<String, Object> observe() throws Exception {
        var definition = new ConnectionRegistry.Definition("fixture", "revision", "HANA fixture",
                "SAP_HANA", "jdbc:sap://fixture:30015", "reader", "test-only", null, null, null);
        var evidence = new LinkedHashMap<String, Object>();
        var workspace = new NativeSqlWorkspace();
        evidence.put("workspaceDatabases", workspace.databases(definition));
        evidence.put("workspaceQuery", workspace.execute(definition, null, "SELECT COUNT(*) FROM BUSINESS.ORDERS", 5).results());
        try {
            workspace.execute(definition, "OTHER", "SELECT 1", 5);
            throw new AssertionError("Workspace switched databases");
        } catch (IllegalArgumentException failure) {
            if (!"SQL_WORKSPACE_DATABASE_UNSUPPORTED".equals(failure.getMessage())) throw failure;
        }
        var explorer = new ConnectionExplorer();
        for (var selection : List.of(
                new ConnectionExplorer.BrowseSelection(null, null, null, null, 5),
                new ConnectionExplorer.BrowseSelection("TENANT", null, null, null, 5),
                new ConnectionExplorer.BrowseSelection("TENANT", "BUSINESS", null, null, 5),
                new ConnectionExplorer.BrowseSelection("TENANT", "BUSINESS", "ORDERS", "1", 5))) {
            var page = explorer.catalog(definition, "fixture", selection);
            evidence.put(page.kind().name(), page.items());
        }
        try {
            explorer.catalog(definition, "fixture", new ConnectionExplorer.BrowseSelection("OTHER", null, null, null, 5));
            throw new AssertionError("Explorer accepted another database");
        } catch (TaskService.Conflict failure) {
            if (!"CONNECTION_EXPLORER_SCOPE_NOT_VISIBLE".equals(failure.getMessage())) throw failure;
        }
        return evidence;
    }
}
