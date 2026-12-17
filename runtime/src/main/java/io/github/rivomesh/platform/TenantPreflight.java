package io.github.rivomesh.platform;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import io.github.rivomesh.Model;

import static io.github.rivomesh.platform.TenantOwnership.DEFAULT;
import static io.github.rivomesh.platform.TenantOwnership.Kind.TASK;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.List;
import java.util.TreeMap;

/** MT-02. Offline inspection only. Never opens the controller, a journal or a database. */
public final class TenantPreflight {
    private TenantPreflight() {}

    public static void main(String[] args) {
        if (args.length != 1 && !(args.length == 2 && "--local-resources".equals(args[1]))) {
            System.err.println("Usage: TenantPreflight <controller.json> [--local-resources]");
            System.exit(2);
        }
        try {
            var file = Path.of(args[0]).toAbsolutePath();
            var report = inspect(file,args.length == 2);
            System.out.println(Model.JSON.writeValueAsString(report));
        } catch (Exception invalid) {
            // Mapping exceptions may contain credential values and internal paths.
            System.err.println("TENANT_PREFLIGHT_INVALID_OR_UNREADABLE_SNAPSHOT");
            System.exit(1);
        }
    }

    static Map<String,Object> inspect(Path file) throws IOException {
        return inspect(file,false);
    }

    static Map<String,Object> inspect(Path file, boolean includeResources) throws IOException {
        if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) throw new IOException();
        var registry = read(file);
        var report = inspect(registry);
        if (registry.version == 2) {
            if (registry.accounts.tenants.isEmpty()) report.put("defaultTaskPreview",previewLocalTasks(registry));
            else if (registry.accounts.formatVersion != AccountDirectory.TENANT_FORMAT)
                report.put("tenantRoleReview",tenantRoleReview(registry.accounts));
        }
        if (includeResources) {
            if (registry.version != 2) throw new IOException();
            var resources = inspectResources(file.getParent(),registry,new java.util.ArrayList<>(),new TreeMap<>());
            report.put(registry.accounts.tenants.isEmpty() ? "defaultResourcePreview" : "localResourceInventory",resources);
            if (writesPending(resources)) report.put("requiresDrain",true);
        }
        return report;
    }

    static boolean writesPending(Map<String,Integer> resources) {
        return resources.get("openWrites") != 0 || resources.get("uncertainWrites") != 0
                || resources.get("pendingWriteAudits") != 0;
    }

    private static void inspectConfigurations(Path backup,TaskService.Registry registry,Map<String,Integer> resources,
                                              Map<String,String> revisions,ManagedFiles files) throws IOException {
        int checked = 0, versions = 0, unmanaged = 0;
        var filenames = new HashSet<String>();
        for (var entry : registry.tasks.entrySet()) {
            var control = entry.getValue();
            var id = entry.getKey();
            String version = control.configurationVersion, hash = control.configurationHash;
            if (version == null && hash == null && control.configurationFile == null) {
                if (control.deletedAt == null) unmanaged++;
                continue;
            }
            String name = control.configurationFile;
            if (version == null || hash == null || name == null || !name.matches(".*\\.ya?ml")
                    || !Path.of(name).getFileName().toString().equals(name) || !filenames.add(name))
                throw new IOException("CONFIG_VERSION_CORRUPT");
            var seen = new HashSet<String>();
            while (version != null) {
                if (!seen.add(version)) throw new IOException("CONFIG_VERSION_CORRUPT");
                var stored = ConfigurationVersions.readBackup(backup.resolve("config-versions"),id,version,hash);
                var document = TaskDefinition.validatedDocument(stored.yaml);
                if (!id.equals(document.path("pipelineId").asText())) throw new IOException("CONFIG_VERSION_CORRUPT");
                // Historical versions retain their materialized endpoints and must not be rebound to today's catalog.
                if (seen.size() == 1 && control.deletedAt == null && control.archivedAt == null)
                    inspectTaskBindings(document,stored.yaml,revisions,files,resources);
                version = stored.version.parent;
                hash = stored.version.parentHash;
                versions++;
            }
            checked++;
        }
        resources.put("verifiedTaskConfigurations",checked);
        resources.put("verifiedConfigurationVersions",versions);
        resources.put("unmanagedTaskConfigurations",unmanaged);
    }

    private static void inspectTaskBindings(com.fasterxml.jackson.databind.JsonNode document,String yaml,
                                            Map<String,String> revisions,ManagedFiles files,Map<String,Integer> counts) {
        var bindings = document.path(ConnectionTaskBindings.METADATA);
        if (!bindings.isMissingNode() && !bindings.isNull()) {
            if (!bindings.isObject()) counts.merge("invalidTaskBindings",1,Integer::sum);
            for (var fields = bindings.fields(); fields.hasNext();) {
                var field = fields.next();
                if ("targets".equals(field.getKey())) {
                    if (!field.getValue().isObject()) counts.merge("invalidTaskBindings",1,Integer::sum);
                    else for (var ref : field.getValue()) inspectBinding(ref,revisions,counts);
                } else inspectBinding(field.getValue(),revisions,counts);
            }
        }
        try {
            var manifest = WorkerJdbcTrust.prepare(document,yaml.getBytes(java.nio.charset.StandardCharsets.UTF_8),files);
            if (manifest != null) counts.merge("verifiedTaskCertificates",manifest.certificates().size(),Integer::sum);
        } catch (java.sql.SQLException | IllegalArgumentException unavailable) {
            counts.merge("tasksWithUnavailableCertificates",1,Integer::sum);
        }
    }

    private static void inspectBinding(com.fasterxml.jackson.databind.JsonNode ref, Map<String,String> revisions,
                                       Map<String,Integer> counts) {
        String id = ref.path("id").textValue(), revision = ref.path("revision").textValue();
        String check;
        if (id == null || id.isBlank() || revision == null || revision.isBlank()) check = "invalidTaskBindings";
        else if (!revisions.containsKey(id)) check = "missingTaskConnections";
        else if (!revision.equals(revisions.get(id))) check = "changedTaskConnectionRevisions";
        else check = "verifiedTaskBindings";
        counts.merge(check,1,Integer::sum);
    }

    static TaskService.Registry read(Path file) throws IOException {
        try (var input = Files.newInputStream(file, LinkOption.NOFOLLOW_LINKS)) {
            return Model.JSON.treeToValue(parse(input), TaskService.Registry.class);
        }
    }

    static com.fasterxml.jackson.databind.node.ObjectNode parse(java.io.InputStream input) throws IOException {
        var reader = Model.JSON.reader().with(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .without(DeserializationFeature.ACCEPT_FLOAT_AS_INT);
        var root = reader.readTree(input);
        if (root == null || !root.path("version").isInt() || !root.path("tasks").isObject()
                || !root.path("requests").isObject() || !root.path("auditOutbox").isArray())
            throw new IOException();
        return (com.fasterxml.jackson.databind.node.ObjectNode) root;
    }

    static Map<String,Object> inspect(TaskService.Registry registry) throws IOException {
        int version = registry.version;
        if (version < 1 || version > 4 || version == 1 && registry.accounts != null
                || version == 2 && registry.accounts == null
                || (version >= 3) != (registry.sharedClusterId != null)
                || (version >= 3) != (registry.sharedAccessIdentity != null)
                || (version == 4) != (registry.globalTaskIdentity != null)
                || (version == 4) != (registry.globalNodeId != null)
                || (version == 4) != (registry.ownerDirectoryIdentity != null)
                || version >= 3 && (!TaskService.uuid(registry.sharedAccessIdentity) || registry.sharedClusterId.isBlank())
                || version == 4 && (!TaskService.uuid(registry.globalTaskIdentity) || registry.globalNodeId.isBlank()
                    || !TaskService.uuid(registry.ownerDirectoryIdentity))) throw new IOException();

        var report = new LinkedHashMap<String,Object>();
        report.put("registryVersion", version);
        report.put("accountAuthority", version >= 3 ? "SHARED" : version == 2 ? "LOCAL" : "CHECK_CONFIGURATION");
        report.put("taskAuthority", version == 4 ? "GLOBAL" : "CHECK_CONTROL_BACKEND");
        var accounts = registry.accounts;
        if (accounts != null) {
            AccountDirectory.validateForMigration(accounts);
            report.put("embeddedDirectory", Map.of(
                    "format", accounts.formatVersion, "users", accounts.users.size(),
                    "organizationBindings", accounts.users.values().stream().filter(u -> u.externalIdentity != null).count(),
                    "activeAdministrators", accounts.users.values().stream()
                            .filter(u -> u.enabled && !u.deleted && u.role == PlatformConfig.Role.ADMIN).count(),
                    "roles", accounts.roles.size(), "taskRoles", accounts.taskRoles.size(),
                    "workspaceRoles", accounts.workspaceRoles.size(), "importedRoles", accounts.importedRoles.size()));
        }
        var counts = new TreeMap<String,Integer>();
        int pending = 0;
        for (var task : registry.tasks.values()) {
            if (task == null || !TaskService.validTaskLifecycle(task) || task.operations == null) throw new IOException();
            counts.merge(task.desired, 1, Integer::sum);
            for (var op : task.operations) {
                if (op == null || op.status == null) throw new IOException();
                if ("PENDING".equals(op.status)) pending++;
            }
        }
        if (version == 2) report.put("permissionReview",permissionReview(accounts));
        report.put("localDesiredStates", counts);
        report.put("pendingOperations", pending);
        report.put("pendingAuditEvents", registry.auditOutbox.size());
        report.put("requiresDrain", pending > 0 || !registry.auditOutbox.isEmpty() || counts.containsKey("RUNNING"));
        report.put("unverified", List.of("LIVE_WORKERS", "CONTROL_BACKEND", "RESOURCE_REFERENCES",
                "BACKUP_COMPLETENESS", "JOURNALS", "CDC_POSITIONS", "REPLICATION_SLOTS", "TARGET_RECEIPTS",
                "AUDIT_CHAIN", "EXTERNAL_CLIENTS"));
        return report;
    }

    // Count effective grants without exposing user identifiers or expanding broad grants to future resources.
    private static Map<String,Object> permissionReview(AccountDirectory.State accounts) {
        int administrators = 0, nodeScoped = 0;
        var unmapped = new TreeMap<String,Integer>();
        for (var user : accounts.users.values()) {
            if (!user.enabled || user.deleted) continue;
            var actor = AccountDirectory.migrationPrincipal(accounts,user);
            if (actor.administers()) {
                administrators++;
                continue;
            }
            if (actor.nodeIds != null) nodeScoped++;
            for (var permission : unmappedPermissions(actor)) unmapped.merge(permission.name(),1,Integer::sum);
        }
        return Map.of("platformAdministrators",administrators,"nodeScopedAccounts",nodeScoped,
                "unmappedPermissionCounts",unmapped);
    }

    // Count policy gaps, not live access. Creator exceptions, node placement and connector
    // capabilities still require review. No identities or resource IDs enter the CLI report.
    static Map<String,Object> tenantRoleReview(AccountDirectory.State state) {
        var owners = new TenantOwnership(state.tenantOwners);
        var gaps = new TreeMap<String,Integer>();
        var future = new TreeMap<String,Integer>();
        int platformMembers = 0, inactive = 0, affected = 0;
        for (var entry : state.tenants.entrySet()) {
            String id = entry.getKey();
            var tenant = entry.getValue();
            for (var userId : tenant.members().keySet()) {
                var user = state.users.get(userId);
                if (user == null || !user.enabled || user.deleted || tenant.status() != TenantDirectory.Status.ACTIVE
                        || tenant.loginMethods().stream().noneMatch(login -> login.hasCredential(user))) {
                    inactive++;
                    continue;
                }
                var actor = AccountDirectory.migrationPrincipal(state,user);
                if (actor.administers()) {
                    platformMembers++;
                    continue;
                }
                var permissions = tenant.permissions(userId);
                var selected = new AccountGrants.Effective(tenant.grantsFor(userId));
                boolean changed = false;
                for (var permission : TenantDirectory.ASSIGNABLE) {
                    if (permission == AccountGrants.Permission.AUDIT_READ) continue; // tenant-only today
                    boolean all = permissions.contains(permission);
                    if (!all && !selected.allows(permission)) continue;
                    boolean missing;
                    if (!permission.scoped()) {
                        missing = !actor.grants.allows(permission);
                    } else {
                        var kind = switch (permission) {
                            case TASK_READ, TASK_CONTROL -> TASK;
                            default -> TenantOwnership.Kind.CONNECTION;
                        };
                        var requested = all ? AccountGrants.ResourceScope.ALL : selected.scope(permission);
                        var ids = owners.restrict(id,kind,requested).ids();
                        var platform = actor.platformScope(permission);
                        missing = !platform.all() && !platform.ids().containsAll(ids);
                        if (all && !platform.all()) future.merge(permission.name(),1,Integer::sum);
                    }
                    if (missing) {
                        gaps.merge(permission.name(),1,Integer::sum);
                        changed = true;
                    }
                }
                if (changed) affected++;
            }
        }
        return Map.of("membershipsWithGrantGaps",affected,"missingPlatformGrantCounts",gaps,
                "futureResourceGrantGaps",future,"platformMemberships",platformMembers,"inactiveMemberships",inactive);
    }

    static java.util.Set<AccountGrants.Permission> unmappedPermissions(AccessControl.Principal actor) {
        var result = java.util.EnumSet.noneOf(AccountGrants.Permission.class);
        for (var permission : AccountGrants.Permission.values()) {
            if (TenantDirectory.CREATION_ROLES.containsKey(permission)
                    || permission.scoped() && TenantDirectory.ASSIGNABLE.contains(permission)) continue;
            if (actor.grants.allows(permission)) result.add(permission);
        }
        if (actor.auditOnly()) result.add(AccountGrants.Permission.AUDIT_READ);
        return result;
    }

    static Map<String,Integer> inspectResources(Path backup) throws IOException {
        return inspectResources(backup,null,new java.util.ArrayList<>(),new TreeMap<>());
    }

    static Map<String,Integer> inspectResources(Path backup,TaskService.Registry registry,
                                                List<TenantOwnership.Assignment> owners,
                                                Map<String,List<String>> creators) throws IOException {
        var files = backup.resolve("managed-files");
        var connections = backup.resolve("connections");
        for (var dir : List.of(backup,files,connections))
            if (!Files.isDirectory(dir,LinkOption.NOFOLLOW_LINKS)) throw new IOException();
        var heads = new java.util.HashMap<String,ManagedFiles.Entry>();
        var store = new ManagedFiles(files,null,null,() -> {});
        var contents = new HashSet<String>();
        try (var paths = Files.newDirectoryStream(files)) {
            for (var path : paths) {
                if (!Files.isRegularFile(path,LinkOption.NOFOLLOW_LINKS)) throw new IOException();
                String name = path.getFileName().toString();
                if (name.startsWith("content-")) contents.add(name);
                else if (name.startsWith("head-")) {
                    String id = name.substring(5);
                    var head = store.entry(id);
                    if (!id.equals(head.id()) || head.kind() == null || head.version() < 1
                            || head.version() > ManagedFiles.MAX_VERSIONS) throw new IOException();
                    heads.put(id,head);
                } else throw new IOException();
            }
        }
        int versions = contents.size();
        for (var head : heads.values()) {
            for (int version = 1; version <= head.version(); version++) {
                if (!contents.remove("content-" + head.id() + "-" + version)) throw new IOException();
                var content = store.download(head.id(),version);
                var meta = content.metadata();
                var bytes = java.util.Base64.getDecoder().decode(content.base64());
                if (meta.version() != version || bytes.length == 0 || bytes.length > ManagedFiles.MAX_BYTES
                        || meta.size() != bytes.length || !ManagedFiles.digest(bytes).equals(meta.sha256())) throw new IOException();
            }
        }
        if (!contents.isEmpty()) throw new IOException();
        var revisions = new TreeMap<String,String>();
        record Certificate(String id, int version) {}
        var references = new java.util.ArrayList<Certificate>();
        ConnectionRegistry.inspectBackup(connections,definition -> {
            revisions.put(definition.id(),definition.revision());
            var creator = definition.creatorAccess();
            if (creator != null && !creator.revoked())
                creators.computeIfAbsent(creator.accountKey(),ignored -> new java.util.ArrayList<>()).add(definition.id());
            definition.trustSelections().map(ref -> new Certificate(ref.id(),ref.version()))
                    .distinct().forEach(references::add);
        });
        int unresolved = 0;
        for (var ref : references) {
            var head = heads.get(ref.id());
            if (head == null || head.kind() != ManagedFiles.Kind.CA || head.archived()
                    || ref.version() < 1 || ref.version() > head.version()) unresolved++;
        }
        var ids = revisions.keySet();
        for (String id : ids) owners.add(new TenantOwnership.Assignment(
                new TenantOwnership.Resource(TenantOwnership.Kind.CONNECTION,id),DEFAULT));
        for (String id : new java.util.TreeSet<>(heads.keySet())) owners.add(new TenantOwnership.Assignment(
                new TenantOwnership.Resource(TenantOwnership.Kind.FILE,id),DEFAULT));
        var inventory = new TreeMap<>(WorkspaceWrites.inspectBackup(backup,ids));
        inventory.putAll(Map.of("connections",ids.size(),"files",heads.size(),"versions",versions,
                "certificateReferences",references.size(),"unresolvedCertificateReferences",unresolved));
        if (registry != null) inspectConfigurations(backup,registry,inventory,revisions,store);
        return inventory;
    }

    // Local candidates only. Never turn a platform role or an orphaned ID into a tenant grant.
    static Map<String,Integer> previewLocalTasks(TaskService.Registry registry) {
        var accounts = registry.accounts;
        var owners = new TenantOwnership(registry.tasks.entrySet().stream()
                .filter(e -> e.getValue().deletedAt == null)
                .map(e -> new TenantOwnership.Assignment(new TenantOwnership.Resource(TASK,e.getKey()),DEFAULT))
                .toList());
        var available = owners.restrict(DEFAULT,TASK,AccountGrants.ResourceScope.ALL).ids();
        var creatorKeys = new HashSet<String>();
        int broad = 0, unresolved = 0, review = 0, readers = 0, operators = 0, changed = 0;
        for (var user : accounts.users.values()) {
            if (user.enabled && !user.deleted) {
                String key = TaskService.queryReaderKey(accounts,user.id);
                creatorKeys.add(key);
                var actor = AccountDirectory.migrationPrincipal(accounts,user);
                // Platform administrators and node-scoped accounts require an explicit migration decision.
                if (actor.administers() || actor.nodeIds != null) review++;
                else {
                    actor = actor.withOwnedTasks(available.stream()
                            .filter(id -> key.equals(registry.tasks.get(id).creatorGrant)).toList());
                    var projected = actor.tenantTasks(owners,DEFAULT);
                    readers += projected.read().ids().size();
                    operators += projected.control().ids().size();
                    for (String id : available) {
                        if (actor.task(id) != projected.read().contains(id)
                                || actor.operatesTask(id) != projected.control().contains(id)) {
                            changed++;
                            break;
                        }
                    }
                }
            }
            if (user.role.readsTasks() && user.taskIds == null) broad++;
            if (user.taskIds != null)
                for (String id : user.taskIds) if (!owners.owns(DEFAULT,TASK,id)) unresolved++;
        }
        var grants = new java.util.ArrayList<AccountGrants.Grant>();
        accounts.users.values().forEach(user -> grants.addAll(user.grants));
        accounts.unifiedRoles().values().forEach(role -> grants.addAll(role.grants()));
        for (var grant : grants) {
            if (grant.permission() != AccountGrants.Permission.TASK_READ
                    && grant.permission() != AccountGrants.Permission.TASK_CONTROL) continue;
            if (grant.scope() == AccountGrants.Scope.ALL) broad++;
            else for (String id : grant.resourceIds()) if (!owners.owns(DEFAULT,TASK,id)) unresolved++;
        }
        int orphaned = 0;
        for (String id : available) {
            String key = registry.tasks.get(id).creatorGrant;
            if (key != null && !creatorKeys.contains(key)) orphaned++;
        }
        return Map.of("nonDeletedTasks",available.size(),"historicalTombstones",registry.tasks.size()-available.size(),
                "accountsRequiringReview",review,"accountsWithTaskDifferences",changed,
                "candidateReadPairs",readers,"candidateControlPairs",operators,
                "unrestrictedTaskScopes",broad,"unresolvedTaskReferences",unresolved,"unmatchedCreatorGrants",orphaned);
    }
}
