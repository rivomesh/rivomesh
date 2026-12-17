package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import io.github.rivomesh.cdc.Codec;
import java.io.*;
import java.nio.file.*;
import java.util.*;

import static io.github.rivomesh.platform.AccountGrants.Permission.*;
import static io.github.rivomesh.platform.TenantOwnership.Kind.*;

/** Offline role cutover. Only the staged controller and private review contain identifiers. */
public final class TenantRoleMigration {
    private TenantRoleMigration() {}

    public static void main(String[] args) {
        try {
            if (args.length != 2) throw new IOException();
            var source = Path.of(args[0]).toRealPath();
            var output = Path.of(args[1]).toAbsolutePath();
            if (output.getParent().toRealPath().startsWith(source)) throw new IOException();
            var file = source.resolve("controller.json");
            if (!Files.isRegularFile(file,LinkOption.NOFOLLOW_LINKS)) throw new IOException();
            var original = Files.readAllBytes(file);
            var root = TenantPreflight.parse(new ByteArrayInputStream(original));
            var registry = Model.JSON.treeToValue(root,TaskService.Registry.class);
            var status = TenantPreflight.inspect(registry);
            if (registry.version != 2 || !registry.accounts.tenants.containsKey(TenantOwnership.DEFAULT))
                throw new IOException();
            var state = registry.accounts;
            if (state.formatVersion == AccountDirectory.TENANT_FORMAT) {
                System.out.println("TENANT_ROLES_CURRENT");
                return;
            }
            if (!registry.auditOutbox.isEmpty() || !Integer.valueOf(0).equals(status.get("pendingOperations")))
                throw new IOException("TENANT_DRAIN_REQUIRED");
            var inventory = new ArrayList<TenantOwnership.Assignment>();
            var creators = new TreeMap<String,List<String>>();
            var resources = TenantPreflight.inspectResources(source,registry,inventory,creators);
            if (TenantPreflight.writesPending(resources)) throw new IOException("TENANT_DRAIN_REQUIRED");
            var expected = new HashSet<TenantOwnership.Resource>();
            inventory.forEach(row -> expected.add(row.resource()));
            registry.tasks.keySet().forEach(id -> expected.add(new TenantOwnership.Resource(TASK,id)));
            for (var row : state.tenantOwners)
                if (!expected.remove(row.resource())) throw new IOException("TENANT_RESOURCE_MISMATCH");
            if (!expected.isEmpty()) throw new IOException("TENANT_RESOURCE_MISMATCH");
            var review = migrate(registry,creators);
            var directory = root.withObject("/accounts");
            directory.put("version",state.version).put("revision",state.revision).put("formatVersion",state.formatVersion);
            directory.remove("browserSecurityRevision");
            directory.set("roles",Model.JSON.valueToTree(state.roles));
            directory.set("tenants",Model.JSON.valueToTree(state.tenants));
            for (var user : state.users.values()) {
                var row = (com.fasterxml.jackson.databind.node.ObjectNode)directory.required("users").required(user.id);
                row.remove(List.of("credentialRevision","taskIds"));
                row.put("role",user.role.name());
                row.set("grants",Model.JSON.valueToTree(user.grants));
            }
            var event = AccountDirectory.event(state,"TENANT_ROLES_MIGRATE",TenantOwnership.DEFAULT,null);
            event.actorId = "tenant-migration";
            event.operationHash = Codec.sha256(original);
            root.withArray("auditOutbox").add(Model.JSON.valueToTree(event));
            var candidate = Model.JSON.writeValueAsBytes(root);
            AccountDirectory.validate(Model.JSON.readValue(candidate,TaskService.Registry.class).accounts);
            Map<String,Object> report = Map.of("sourceDigest",event.operationHash,"candidateDigest",Codec.sha256(candidate),
                    "memberships",review.size(),"resources",state.tenantOwners.size());
            TenantMigration.stage(output,new TenantMigration.Prepared(original,candidate,Model.JSON.writeValueAsBytes(review),report));
            System.out.println(Model.JSON.writeValueAsString(report));
        } catch (Exception error) {
            System.err.println(error instanceof IOException && Objects.toString(error.getMessage(),"").matches("TENANT_[A-Z_]+")
                    ? error.getMessage() : "TENANT_ROLE_BACKUP_INVALID");
            System.exit(1);
        }
    }

    static List<Map<String,Object>> migrate(TaskService.Registry registry,Map<String,List<String>> creators) throws IOException {
        var state = registry.accounts;
        AccountDirectory.validate(state);
        if (state.formatVersion == AccountDirectory.TENANT_FORMAT) return List.of();
        var owners = new TenantOwnership(state.tenantOwners);
        var report = new ArrayList<Map<String,Object>>();
        var result = new TreeMap<String,TenantDirectory.Tenant>();
        for (var entry : state.tenants.entrySet()) {
            String id = entry.getKey();
            var tenant = entry.getValue();
            var members = new TreeMap<String,Set<String>>();
            var selected = new TreeMap<String,List<AccountGrants.Grant>>();
            var definitions = new TreeMap<>(tenant.customRoles());
            for (var membership : tenant.members().entrySet()) {
                var user = state.users.get(membership.getKey());
                var prior = AccountDirectory.principal(state,user).tenantMember();
                var roles = new TreeSet<>(membership.getValue());
                var permissions = tenant.permissions(user.id);
                var grants = new AccountGrants.Effective(tenant.selectedGrants().getOrDefault(user.id,List.of()));
                var all = EnumSet.noneOf(AccountGrants.Permission.class);
                var rows = new ArrayList<AccountGrants.Grant>();
                var key = TaskService.queryReaderKey(state,user.id);
                var created = new HashSet<>(key == null ? List.<String>of() : creators.getOrDefault(key,List.of()));
                created.removeIf(resource -> !owners.owns(id,CONNECTION,resource));
                var tasks = registry.tasks.entrySet().stream().filter(e -> key != null && key.equals(e.getValue().creatorGrant)
                        && e.getValue().deletedAt == null && owners.owns(id,TASK,e.getKey())).map(Map.Entry::getKey).sorted().toList();
                for (var permission : TenantDirectory.ASSIGNABLE) {
                    var platform = prior.platformScope(permission);
                    boolean broad = permissions.contains(permission);
                    if (!permission.scoped()) {
                        if (broad && (permission == AUDIT_READ || platform.all())) all.add(permission);
                        continue;
                    }
                    var requested = broad ? AccountGrants.ResourceScope.ALL : grants.scope(permission);
                    if (permission == TASK_READ)
                        requested = requested.union(permissions.contains(TASK_CONTROL) ? AccountGrants.ResourceScope.ALL : grants.scope(TASK_CONTROL));
                    var kind = permission == TASK_READ || permission == TASK_CONTROL ? TASK : CONNECTION;
                    if (kind == TASK && !(permissions.contains(TASK_CREATE) && prior.grants.allows(TASK_CREATE)))
                        for (String task : tasks) if (requested.contains(task) && !platform.contains(task))
                            throw new IOException("TENANT_CREATOR_REVIEW_REQUIRED");
                    if (requested.all() && platform.all()) { all.add(permission); continue; }
                    var allowed = owners.restrict(id,kind,requested.intersect(platform));
                    // Never turn a revocable creator exception into an unconditional selected grant.
                    if (TenantDirectory.CREATOR_PERMISSIONS.contains(permission) && !(permissions.contains(CONNECTION_CREATE)
                            && prior.grants.allows(CONNECTION_CREATE)))
                        for (String connection : created) if (requested.contains(connection) && !platform.contains(connection))
                            throw new IOException("TENANT_CREATOR_REVIEW_REQUIRED");
                    if (allowed.available()) rows.add(new AccountGrants.Grant(permission,AccountGrants.Scope.SELECTED,List.copyOf(allowed.ids())));
                }
                roles.removeIf(role -> !role.equals("TENANT_ADMIN") && !TenantDirectory.FILE_ROLES.contains(role)
                        && (!definitions.containsKey(role) && TenantDirectory.BUSINESS_ROLES.stream().noneMatch(r -> r.name().equals(role))
                        || !all.containsAll(tenant.rolePermissions(role))));
                var remaining = all.clone();
                roles.forEach(role -> remaining.removeAll(tenant.rolePermissions(role)));
                if (!remaining.isEmpty()) {
                    var name = "grant-"+AccountDirectory.hash(remaining.toString()).substring(0,16);
                    if (definitions.putIfAbsent(name,remaining) != null && !definitions.get(name).equals(remaining)) throw new IOException();
                    roles.add(name);
                }
                if (roles.isEmpty() || !rows.isEmpty()) roles.add("TENANT_MEMBER");
                if (!rows.isEmpty()) selected.put(user.id,rows);
                members.put(user.id,roles);
                var review = new TreeMap<String,Object>();
                review.put("tenant",id); review.put("account",user.id); review.put("nodeIds",user.nodeIds);
                review.put("priorPlatformRole",user.role);
                review.put("before",membership.getValue()); review.put("after",roles);
                review.put("tenantWide",all); review.put("selected",rows);
                review.put("creatorTasks",tasks); review.put("creatorConnections",new TreeSet<>(created));
                report.add(review);
            }
            result.put(id,new TenantDirectory.Tenant(tenant.name(),tenant.status(),tenant.loginMethods(),members,
                    definitions,selected,Math.incrementExact(tenant.version()),tenant.quotas()));
        }
        state.tenants = result;
        for (var user : state.users.values()) {
            // The old multi-tenant auditor could not read platform audit. Require an explicit new appointment.
            if (user.role != PlatformConfig.Role.ADMIN) user.role = PlatformConfig.Role.MEMBER;
            user.taskIds = null;
            user.credentialRevision = null;
            user.grants = platformGrants(user.grants);
        }
        state.roles.entrySet().removeIf(e -> platformGrants(e.getValue().grants()).isEmpty());
        state.roles.replaceAll((id,role) -> new AccountGrants.Role(role.name(),platformGrants(role.grants()),role.members()));
        state.formatVersion = AccountDirectory.TENANT_FORMAT;
        state.version = Math.incrementExact(state.version);
        state.revision = UUID.randomUUID().toString();
        state.browserSecurityRevision = null;
        AccountDirectory.validate(state);
        return report;
    }

    private static List<AccountGrants.Grant> platformGrants(List<AccountGrants.Grant> grants) {
        return grants.stream().filter(g -> g.permission().active() && !TenantDirectory.ASSIGNABLE.contains(g.permission())).toList();
    }
}
