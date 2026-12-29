package io.github.rivomesh.platform;

import java.util.TreeMap;
import java.util.TreeSet;

/** Inspect packaged providers with the same optional driver classpath as the deployment. No remote calls. */
public final class WorkspaceInventory {
    public static void main(String[] args) {
        var extensions = WorkspaceExtensions.local();
        var groups = new TreeMap<String, TreeSet<String>>();
        for (var product : ConnectionRegistry.products()) {
            var id = (String) product.get("id");
            boolean writer = WorkspaceWriter.supports(id);
            if (writer != (extensions.lineage(id) != null) || writer != (extensions.planner(id) != null)
                    || writer != Boolean.TRUE.equals(product.get("workspaceWrites"))) {
                throw new AssertionError("Incomplete grid registration for " + id);
            }
            String mode = ConnectionRegistry.tenantSqlProduct(id) ? "SQL"
                    : MountedFileWorkspace.supports(id) ? "FILE"
                    : NativeDataWorkspace.supports(id) ? "DATA"
                    : MessageWorkspace.example(id) != null ? "MESSAGE"
                    : MessageWorkspace.streamCatalog(id) ? "STREAM"
                    : MessageWorkspace.hasDirectory(id) ? "DIRECTORY" : "NONE";
            // A metadata-only provider must not imply access to message contents.
            if (MessageWorkspace.hasDirectory(id) && !java.util.Set.of("MESSAGE", "STREAM", "DIRECTORY").contains(mode))
                throw new AssertionError("Conflicting directory registration for " + id);
            if (args.length>0 && args[0].equals("--details")) {
                System.out.printf("%s | %s | catalog=%s | restrictedSQL=%s | grid=%s | directory=%s%n",
                        id,mode,ConnectionExplorer.capability(id),NativeQueryProfile.supports(id),
                        writer,MessageWorkspace.hasDirectory(id) || mode.equals("STREAM"));
            }
            if (writer && !mode.equals("SQL")) throw new AssertionError("No SQL route for " + id);
            groups.computeIfAbsent(writer ? "GRID" : mode, key -> new TreeSet<>()).add(id);
        }
        if (groups.isEmpty()) throw new AssertionError("Missing products");
        groups.forEach((mode, ids) -> System.out.println(mode + " (" + ids.size() + ") " + ids));
    }
}
