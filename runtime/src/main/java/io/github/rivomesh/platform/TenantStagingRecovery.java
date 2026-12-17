package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import java.io.IOException;
import java.nio.file.*;
import java.util.*;
import java.util.regex.Pattern;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;

/** Build a resource-only candidate from a drained offline backup. Never mutate the input. */
final class TenantStagingRecovery {
    private static final Pattern CONTENT = Pattern.compile("content-("+ManagedFiles.ID+")-([1-9][0-9]?)");

    public static void main(String[] args) {
        try {
            if (args.length != 2) throw new IOException();
            System.out.println(Model.JSON.writeValueAsString(prepare(Path.of(args[0]),Path.of(args[1]))));
        } catch (Exception invalid) {
            System.err.println("TENANT_STAGING_REVIEW_REQUIRED");
            System.exit(1);
        }
    }

    static Map<String,Integer> prepare(Path backup,Path output) throws IOException {
        Path controller = backup.resolve("controller.json");
        Path connections = backup.resolve("connections"), files = backup.resolve("managed-files");
        for (Path dir : List.of(backup,connections,files))
            if (!Files.isDirectory(dir,NOFOLLOW_LINKS)) throw new IOException();
        if (!Files.isRegularFile(controller,NOFOLLOW_LINKS)
                || output.toAbsolutePath().getParent().toRealPath().startsWith(backup.toRealPath())) throw new IOException();
        var registry = TenantPreflight.read(controller);
        if (registry.version != 2 || registry.accounts == null
                || !Boolean.FALSE.equals(TenantPreflight.inspect(registry).get("requiresDrain")))
            throw new IOException("TENANT_OFFLINE_LOCAL_REQUIRED");
        var owners = new TenantOwnership(registry.accounts.tenantOwners);
        var reserved = new HashSet<String>();
        ConnectionRegistry.inspectRecords(connections,true,entry -> {
            if (entry.creatorAccess() != null && !entry.creatorAccess().revoked()
                    && !owners.assigned(TenantOwnership.Kind.CONNECTION,entry.id())
                    && Files.notExists(connections.resolve(entry.id()+".connection"),NOFOLLOW_LINKS))
                reserved.add(entry.id()+".pending");
        });
        var store = new ManagedFiles(files,null,null,()->{});
        var unpublished = new HashSet<String>();
        try (var entries = Files.newDirectoryStream(files,"content-*")) {
            for (Path path : entries) {
                var matcher = CONTENT.matcher(path.getFileName().toString());
                if (!matcher.matches() || !Files.isRegularFile(path,NOFOLLOW_LINKS)) throw new IOException();
                String id = matcher.group(1);
                int version = Integer.parseInt(matcher.group(2));
                var head = files.resolve("head-"+id);
                if (!Files.notExists(head,NOFOLLOW_LINKS) && !Files.isRegularFile(head,NOFOLLOW_LINKS)) throw new IOException();
                int published = Files.notExists(head,NOFOLLOW_LINKS) ? 0 : store.entry(id).version();
                if (version <= published) continue;
                // After an ownership commit, only the original signed-in caller can finish publication.
                if (version != published+1 || version > ManagedFiles.MAX_VERSIONS
                        || published == 0 && owners.assigned(TenantOwnership.Kind.FILE,id)) throw new IOException();
                var record = Model.JSON.readValue(PrivateFiles.read(path,ManagedFiles.MAX_UPLOAD_BODY_BYTES),ManagedFiles.Content.class);
                var bytes = Base64.getDecoder().decode(record.base64());
                if (record.metadata().version() != version || record.metadata().size() != bytes.length
                        || bytes.length == 0 || bytes.length > ManagedFiles.MAX_BYTES
                        || !ManagedFiles.digest(bytes).equals(record.metadata().sha256())) throw new IOException();
                unpublished.add(matcher.group());
            }
        }
        Path target = output.toAbsolutePath();
        if (!Files.notExists(target,NOFOLLOW_LINKS)) throw new FileAlreadyExistsException("TENANT_OUTPUT_EXISTS");
        Path work = Files.createTempDirectory(target.getParent(),".tenant-review-");
        try {
            copy(connections,work,reserved);
            copy(files,work,unpublished);
            var counts = TenantPreflight.inspectResources(work);
            var ids = new HashSet<String>();
            ConnectionRegistry.inspectBackup(work.resolve("connections"),entry -> ids.add(entry.id()));
            if (counts.get("unresolvedCertificateReferences") != 0
                    || TenantPreflight.writesPending(WorkspaceWrites.inspectBackup(backup,ids))) throw new IOException();
            PrivateFiles.moveWithinDirectory(work,target);
            return Map.of("excludedConnections",reserved.size(),"excludedVersions",unpublished.size(),
                    "connections",counts.get("connections"),"files",counts.get("files"),"versions",counts.get("versions"));
        } catch (IOException | RuntimeException failure) {
            // Only this invocation's private staging directory can contain copied keys.
            if (Files.isDirectory(work,NOFOLLOW_LINKS)) try (var paths = Files.walk(work)) {
                for (var path : paths.sorted(java.util.Comparator.reverseOrder()).toList()) Files.deleteIfExists(path);
            } catch (IOException cleanup) { failure.addSuppressed(cleanup); }
            throw failure;
        }
    }

    private static void copy(Path directory,Path work,Set<String> excluded) throws IOException {
        Path target = Files.createDirectory(work.resolve(directory.getFileName()));
        try (var entries = Files.newDirectoryStream(directory)) {
            for (Path file : entries) {
                if (!Files.isRegularFile(file,NOFOLLOW_LINKS)) throw new IOException();
                String name = file.getFileName().toString();
                if (!excluded.contains(name))
                    PrivateFiles.write(target.resolve(name),PrivateFiles.read(file,ManagedFiles.MAX_UPLOAD_BODY_BYTES));
            }
        }
    }
}
