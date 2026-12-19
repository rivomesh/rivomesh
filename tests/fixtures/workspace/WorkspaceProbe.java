package io.github.rivomesh.platform;

import io.github.rivomesh.api.WorkspaceExtension.Action;
import io.github.rivomesh.api.NativeSnapshotProvider.Login;
import io.github.rivomesh.api.WorkspaceExtension.Browser;
import java.util.List;
import java.util.Set;

public final class WorkspaceProbe {
    public static void main(String[] args) throws Exception {
        String product = args[0];
        var installed = !args[1].equals("NONE");
        var catalog = ConnectionRegistry.products();
        var row = catalog.stream().filter(entry -> product.equals(entry.get("id"))).findFirst();
        if (row.isPresent() != installed || (JdbcWorkspaces.find(product) != null) != installed)
            throw new AssertionError("catalog mismatch");
        var extensions = WorkspaceExtensions.local();
        var actions = Set.of(Action.BROWSE, Action.UPDATE);
        var scope = new WorkspaceExtensions.Scope(actions, actions, actions, actions, actions, actions, actions);
        var key = new WorkspaceExtensions.Key(product, "example.read");
        if (extensions.decide(key, 1, Action.BROWSE, scope).allowed() != installed
                || extensions.decide(key, 1, Action.UPDATE, scope).allowed())
            throw new AssertionError("availability mismatch");
        if (installed) {
            var form = io.github.rivomesh.Model.JSON.valueToTree(row.orElseThrow());
            if (!"NONE".equals(form.at("/connectionForm/authentication").asText())
                    || form.at("/jdbcConsoleText/labels/exampleEndpoint").size() != 2)
                throw new AssertionError("form missing");
            var available = extensions.available(product, scope);
            if (available.size() != 1 || !available.getFirst().declared().view().name().equals(args[1]))
                throw new AssertionError("view mismatch");
            var entry = extensions.inventory().stream().filter(e -> e.descriptor().product().equals(product))
                    .findFirst().orElseThrow();
            var browser = (Browser) entry.implementation();
            var preview = browser.browse(new Login("jdbc:example:sample", "", null, null), "example",
                    entry.descriptor().rowLimit());
            if (!preview.rows().equals(List.of(List.of(args[1])))) throw new AssertionError("unexpected read");
            var result = new NativeSqlWorkspace.Tabular(preview.columns(), preview.rows(), null, preview.truncated());
            var audit = WorkspaceSqlAudit.start("{\"handle\":\"example\"}", "fixture", "local", "SQL")
                    .finished(new NativeSqlWorkspace.Execution(List.of(result), 1, false));
            if (audit.returnedRows() != 1 || audit.statement().contains("example")
                    || !"EXECUTED".equals(audit.outcome())) throw new AssertionError("read summary mismatch");
            var revoked = new WorkspaceExtensions.Scope(actions, actions, actions, Set.of(), actions, actions, actions);
            if (extensions.decide(key, 1, Action.BROWSE, revoked).allowed()) throw new AssertionError("revoked");
        }
        System.out.println("PASS " + product + " " + args[1] + " unrelated=" +
                catalog.stream().filter(entry -> !product.equals(entry.get("id")))
                        .map(entry -> entry.get("id").toString()).sorted().toList().hashCode());
    }
}
