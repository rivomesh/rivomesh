package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.*;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.*;

import static io.github.rivomesh.platform.TenantOwnership.DEFAULT;
import static io.github.rivomesh.platform.TenantOwnership.Kind;
import static io.github.rivomesh.platform.AccountGrants.Permission.*;

/** Offline rehearsal only. Never installs a controller, starts workers or opens a database. */
public final class TenantMigration {
    static final String ACTION = "ACCOUNT_TENANT_MIGRATE";
    private TenantMigration() {}

    public static void main(String[] args) {
        if (args.length != 4) {
            System.err.println("Usage: TenantMigration <backup-dir> <new-output-dir> <administrator-id> <PASSWORD|TOKEN|OIDC>[,...]");
            System.exit(2);
        }
        try {
            var report = rehearse(Path.of(args[0]),Path.of(args[1]),args[2],parseLogins(args[3]));
            System.out.println(Model.JSON.writeValueAsString(report));
        } catch (Exception failure) {
            // Do not include paths, account identifiers or parsing exceptions in diagnostics.
            String code = failure.getMessage();
            if (failure instanceof IOException && code != null && Set.of("CONFIG_VERSION_CORRUPT","TENANT_LOGIN_REQUIRED","TENANT_LOGIN_INVALID",
                    "TENANT_TASK_BINDING_INVALID","TENANT_TASK_CONNECTION_MISSING","TENANT_TASK_REVISION_CHANGED",
                    "TENANT_TASK_CA_UNAVAILABLE","TENANT_CA_UNRESOLVED","TENANT_WORKSPACE_WRITES_PENDING").contains(code))
                System.err.println(code);
            else System.err.println("TENANT_REHEARSAL_FAILED");
            System.exit(1);
        }
    }

    static TenantDirectory.Login[] parseLogins(String input) throws IOException {
        try {
            return Arrays.stream(input.split(",",-1)).map(TenantDirectory.Login::valueOf)
                    .toArray(TenantDirectory.Login[]::new);
        } catch (IllegalArgumentException invalid) {
            throw new IOException("TENANT_LOGIN_INVALID");
        }
    }

    static Map<String,Object> rehearse(Path source, Path output, String admin, TenantDirectory.Login... methods)
            throws IOException {
        var logins = checkedLogins(methods);
        if (output.toAbsolutePath().getParent().toRealPath().startsWith(source.toRealPath()))
            throw new IOException("TENANT_BACKUP_INVALID");
        var plan = prepare(source,admin,logins);
        return stage(output,plan);
    }

    static Map<String,Object> stage(Path output,Prepared plan) throws IOException {
        var original = plan.original();
        var candidate = plan.candidate();
        Files.createDirectory(output,PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
        PrivateFiles.write(output.resolve("controller.original"),original);
        PrivateFiles.write(output.resolve("permission-review.json"),plan.review());
        PrivateFiles.write(output.resolve("controller.candidate"),candidate);
        if (!Arrays.equals(original,Files.readAllBytes(output.resolve("controller.original")))
                || !Arrays.equals(candidate,Files.readAllBytes(output.resolve("controller.candidate"))))
            throw new IOException("TENANT_BACKUP_MISMATCH");
        return plan.report();
    }

    record Prepared(byte[] original, byte[] candidate, byte[] review, Map<String,Object> report) {}

    static EnumSet<TenantDirectory.Login> checkedLogins(TenantDirectory.Login... methods) throws IOException {
        var logins = EnumSet.noneOf(TenantDirectory.Login.class);
        for (var method : methods)
            if (!logins.add(method)) throw new IOException("TENANT_LOGIN_INVALID");
        if (logins.isEmpty()) throw new IOException("TENANT_LOGIN_INVALID");
        return logins;
    }

    static Prepared prepare(Path source, String admin, EnumSet<TenantDirectory.Login> logins) throws IOException {
        if (!Files.isDirectory(source,LinkOption.NOFOLLOW_LINKS)) throw new IOException("TENANT_BACKUP_INVALID");
        Path file = source.resolve("controller.json");
        if (!Files.isRegularFile(file,LinkOption.NOFOLLOW_LINKS)) throw new IOException("TENANT_BACKUP_INVALID");
        byte[] original = Files.readAllBytes(file);
        var root = TenantPreflight.parse(new ByteArrayInputStream(original));
        var registry = Model.JSON.treeToValue(root,TaskService.Registry.class);
        var report = TenantPreflight.inspect(registry);
        if (registry.version != 2 || !Integer.valueOf(0).equals(report.get("pendingOperations"))
                || registry.tasks.values().stream().anyMatch(task -> "RUNNING".equals(task.desired)))
            throw new IOException("TENANT_OFFLINE_LOCAL_REQUIRED");
        if (!registry.auditOutbox.isEmpty()) {
            // Preserve a staged receipt on replay. Every other pending event requires a drained backup.
            var event = registry.auditOutbox.getFirst();
            if (registry.auditOutbox.size() != 1 || !registry.accounts.tenants.containsKey(DEFAULT)
                    || !"ACCOUNT_COMMITTED".equals(event.kind) || !ACTION.equals(event.action)
                    || !DEFAULT.equals(event.subjectId) || event.accessVersion != registry.accounts.version
                    || !Objects.equals(event.accessRevision,registry.accounts.revision)
                    || !Objects.equals(event.accessIdentity,registry.accounts.identity))
                throw new IOException("TENANT_AUDIT_PENDING");
        }
        var preview = TenantPreflight.previewLocalTasks(registry);
        if (!Integer.valueOf(0).equals(preview.get("unresolvedTaskReferences"))
                || !Integer.valueOf(0).equals(preview.get("accountsWithTaskDifferences")))
            throw new IOException("TENANT_TASK_REVIEW_REQUIRED");
        var accounts = registry.accounts;
        var assignments = new ArrayList<TenantOwnership.Assignment>();
        var creators = new HashMap<String,List<String>>();
        var resources = TenantPreflight.inspectResources(source,registry,assignments,creators);
        if (TenantPreflight.writesPending(resources))
            throw new IOException("TENANT_WORKSPACE_WRITES_PENDING");
        if (resources.get("unresolvedCertificateReferences") != 0) throw new IOException("TENANT_CA_UNRESOLVED");
        if (resources.containsKey("invalidTaskBindings")) throw new IOException("TENANT_TASK_BINDING_INVALID");
        if (resources.containsKey("missingTaskConnections")) throw new IOException("TENANT_TASK_CONNECTION_MISSING");
        if (resources.containsKey("changedTaskConnectionRevisions")) throw new IOException("TENANT_TASK_REVISION_CHANGED");
        if (resources.containsKey("tasksWithUnavailableCertificates")) throw new IOException("TENANT_TASK_CA_UNAVAILABLE");
        for (String id : new TreeSet<>(registry.tasks.keySet()))
            assignments.add(new TenantOwnership.Assignment(new TenantOwnership.Resource(Kind.TASK,id),DEFAULT));
        String previous = AuditStore.hash(accounts.revision);
        boolean imported = migrate(registry,assignments,creators,admin,logins);
        // Keep all unrelated fields, including unknown task and checkpoint fields, as stored.
        if (imported) {
            var directory = (com.fasterxml.jackson.databind.node.ObjectNode) root.get("accounts");
            if (accounts.requiresRoleDirectoryMigration()) {
                // Convert only the candidate. Replay below must derive the same ownership and grants.
                var review = permissionReview(registry);
                for (var user : accounts.users.values()) if (user.role.retired()) {
                    var row = (com.fasterxml.jackson.databind.node.ObjectNode) directory.required("users").required(user.id);
                    row.put("role",user.role.effective().name());
                    row.remove("taskIds");
                }
                accounts.migrateRoles();
                directory.remove(List.of("workspaceRoles","taskRoles","importedRoles"));
                directory.put("formatVersion",accounts.formatVersion);
                var roles = directory.withObject("/roles");
                accounts.roles.forEach((id,role) -> {
                    if (!roles.has(id)) roles.set(id,Model.JSON.valueToTree(role));
                });
                if (!review.equals(permissionReview(registry))) throw new IOException("TENANT_ROLE_REVIEW_REQUIRED");
            }
            directory.put("version",accounts.version).put("revision",accounts.revision);
            directory.remove("browserSecurityRevision");
            var event = AccountDirectory.event(accounts,"TENANT_MIGRATE",DEFAULT,null);
            event.actorId = "tenant-migration";
            event.operationHash = previous;
            root.withArray("auditOutbox").add(Model.JSON.valueToTree(event));
            directory.set("tenants",Model.JSON.valueToTree(accounts.tenants));
            directory.set("tenantOwners",Model.JSON.valueToTree(accounts.tenantOwners));
        }
        AccountDirectory.validate(accounts);
        byte[] candidate = imported ? Model.JSON.writeValueAsBytes(root) : original;
        var checked = Model.JSON.readValue(candidate,TaskService.Registry.class);
        AccountDirectory.validate(checked.accounts);
        if (migrate(checked,assignments,creators,admin,logins)) throw new IOException("TENANT_REPLAY_CHANGED");
        byte[] review = Model.JSON.writeValueAsBytes(permissionReview(checked));
        return new Prepared(original,candidate,review,Map.of("resources",resources,"tasks",registry.tasks.size(),"members",accounts.tenants.get(DEFAULT).members().size(),
                "permissionReview",report.get("permissionReview"),"unverified",report.get("unverified"),
                "replayed",!imported,"installed",false));
    }

    // This account-level review belongs alongside the protected candidate, never in CLI output.
    private static Map<String,Object> permissionReview(TaskService.Registry registry)
            throws IOException {
        var accounts = registry.accounts;
        var owners = liveOwners(registry,accounts.tenantOwners);
        var report = new TreeMap<String,Object>();
        for (var user : accounts.users.values()) {
            if (!user.enabled || user.deleted) continue;
            var actor = AccountDirectory.migrationPrincipal(accounts,user);
            var matches = accounts.tenants.get(DEFAULT).loginMethods().stream()
                    .filter(login -> login.hasCredential(user)).toList();
            var member = matches.isEmpty() ? null : TenantDirectory.membership(accounts,user.id,matches.getFirst(),DEFAULT);
            var roles = member == null ? Set.of() : member.roles();
            var key = TaskService.queryReaderKey(accounts,user.id);
            var before = tasks(registry,actor,key,owners);
            var after = member == null ? new AccessControl.Principal.TenantTasks(
                    AccountGrants.ResourceScope.EMPTY,AccountGrants.ResourceScope.EMPTY) : member.tasks(owners);
            if (!actor.administers() && !before.equals(after)) throw new IOException("TENANT_TASK_REVIEW_REQUIRED");
            var selected = new TreeMap<String,Integer>();
            if (member != null) for (var grant : member.selectedGrants())
                selected.put(grant.permission().name(),grant.resourceIds().size());
            report.put(user.id,Map.ofEntries(
                    Map.entry("platformRole",actor.role), Map.entry("tenantRoles",roles),
                    Map.entry("hasLoginCredential",!matches.isEmpty()), Map.entry("matchingLoginMethods",matches),
                    Map.entry("unmappedPermissions",TenantPreflight.unmappedPermissions(actor)),
                    Map.entry("previousTaskRead",before.read().ids().size()), Map.entry("previousTaskControl",before.control().ids().size()),
                    Map.entry("candidateTaskRead",after.read().ids().size()), Map.entry("candidateTaskControl",after.control().ids().size()),
                    Map.entry("platformOnly",actor.administers()), Map.entry("selectedResourceCounts",selected)));
        }
        return report;
    }

    private static TenantOwnership liveOwners(TaskService.Registry registry,List<TenantOwnership.Assignment> assignments) {
        return new TenantOwnership(assignments.stream().filter(a -> a.resource().kind() != Kind.TASK
                || registry.tasks.get(a.resource().id()).deletedAt == null).toList());
    }

    private static AccessControl.Principal.TenantTasks tasks(TaskService.Registry registry,AccessControl.Principal actor,
                                                             String key,TenantOwnership owners) {
        return actor.withOwnedTasks(registry.tasks.entrySet().stream()
                .filter(e -> e.getValue().deletedAt == null && key.equals(e.getValue().creatorGrant))
                .map(Map.Entry::getKey).toList()).tenantTasks(owners,DEFAULT);
    }

    private static boolean migrate(TaskService.Registry registry, List<TenantOwnership.Assignment> assignments,
                                   Map<String,List<String>> creators,
                                   String admin, Set<TenantDirectory.Login> logins) throws IOException {
        var state = registry.accounts;
        var owner = state.users.get(admin);
        if (owner == null || !owner.enabled || owner.deleted || owner.role != PlatformConfig.Role.ADMIN)
            throw new IOException("TENANT_ADMIN_REQUIRED");
        var index = liveOwners(registry,assignments);
        var members = new TreeMap<String,Set<String>>();
        members.put(admin,Set.of("TENANT_ADMIN"));
        var selections = new TreeMap<String,List<AccountGrants.Grant>>();
        var creatorKeys = new HashSet<String>();
        for (var user : state.users.values()) {
            if (!user.enabled || user.deleted) continue;
            String key = TaskService.queryReaderKey(state,user.id);
            creatorKeys.add(key);
            var actor = AccountDirectory.migrationPrincipal(state,user);
            if (actor.administers()) continue;
            if (actor.nodeIds != null) throw new IOException("TENANT_NODE_REVIEW_REQUIRED");
            var tasks = tasks(registry,actor,key,index);
            var rows = new ArrayList<AccountGrants.Grant>();
            select(rows,TASK_READ,tasks.read());
            select(rows,TASK_CONTROL,tasks.control());
            var created = AccountGrants.ResourceScope.selected(creators.getOrDefault(key,List.of()));
            for (var permission : TenantDirectory.ASSIGNABLE) {
                if (!permission.scoped() || permission == TASK_READ || permission == TASK_CONTROL) continue;
                var granted = actor.grants.scope(permission);
                if (TenantDirectory.CREATOR_PERMISSIONS.contains(permission)) granted = granted.union(created);
                var scope = index.restrict(DEFAULT,Kind.CONNECTION,granted);
                if (!granted.all() && !scope.equals(granted)) throw new IOException("TENANT_CONNECTION_UNRESOLVED");
                select(rows,permission,scope);
            }
            var roles = new TreeSet<String>();
            TenantDirectory.CREATION_ROLES.forEach((permission,role) -> {
                if (actor.grants.allows(permission)) roles.add(role.name());
            });
            if (!rows.isEmpty()) {
                roles.add("TENANT_MEMBER");
                selections.put(user.id,List.copyOf(rows));
            }
            if (!roles.isEmpty()) members.put(user.id,roles);
        }
        if (!creatorKeys.containsAll(creators.keySet())) throw new IOException("TENANT_CREATOR_UNRESOLVED");
        for (var task : registry.tasks.values())
            if (task.deletedAt == null && task.creatorGrant != null && !creatorKeys.contains(task.creatorGrant))
                throw new IOException("TENANT_CREATOR_UNRESOLVED");
        for (var id : members.keySet()) {
            var user = state.users.get(id);
            if (logins.stream().noneMatch(method -> method.hasCredential(user)))
                throw new IOException("TENANT_LOGIN_REQUIRED");
        }
        var tenant = new TenantDirectory.Tenant("Default",TenantDirectory.Status.ACTIVE,logins,members,Map.of(),selections,1);
        var existing = state.tenants.get(DEFAULT);
        if (existing != null) {
            if (!existing.equals(tenant) || !state.tenantOwners.equals(assignments))
                throw new IOException("TENANT_REPLAY_CONFLICT");
            return false;
        }
        if (!state.tenantOwners.isEmpty()) throw new IOException("TENANT_OWNERSHIP_EXISTS");
        state.tenantOwners = List.copyOf(assignments);
        state.tenants.put(DEFAULT,tenant);
        state.version = Math.incrementExact(state.version);
        state.revision = UUID.randomUUID().toString();
        state.browserSecurityRevision = null;
        return true;
    }

    private static void select(List<AccountGrants.Grant> rows, AccountGrants.Permission permission,
                               AccountGrants.ResourceScope scope) {
        if (scope.available()) rows.add(new AccountGrants.Grant(permission,AccountGrants.Scope.SELECTED,
                List.copyOf(scope.ids())));
    }
}
