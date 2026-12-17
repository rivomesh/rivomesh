package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;
import io.github.rivomesh.platform.AccountGrants.Permission;

import static io.github.rivomesh.platform.AccountGrants.Permission.*;

/** Tenant memberships are independent of platform roles and never modify global grants. */
final class TenantDirectory {
    static final Map<Permission,Role> CREATION_ROLES = Map.of(
            TASK_CREATE,Role.TASK_CREATOR, CONNECTION_CREATE,Role.CONNECTION_CREATOR);
    static final Set<Permission> CREATOR_PERMISSIONS = Set.of(CONNECTION_TEST,CONNECTION_CONTROL,CONNECTION_CONFIGURE);
    static final Set<String> FILE_ROLES = Set.of(Role.FILE_USER.name(),Role.FILE_DOWNLOADER.name(),Role.FILE_MANAGER.name());
    static final String SAVE = "TENANT_SAVE";
    static final String SETTINGS = "TENANT_SETTINGS";
    enum Login {
        PASSWORD, TOKEN, OIDC;

        boolean hasCredential(AccountDirectory.User user) {
            return switch (this) {
                case PASSWORD -> user.passwordVerifier != null;
                case TOKEN -> user.tokenHash != null;
                case OIDC -> user.externalIdentity != null;
            };
        }
    }
    enum Status { ACTIVE, SUSPENDED, ARCHIVED }
    enum Quota {
        MEMBERS, CONNECTIONS, FILES, FILE_BYTES, TASKS, CONCURRENT_TASKS, CONCURRENT_QUERIES, CONCURRENT_PROBES;
        void check(Long limit,long usage) {
            if (limit != null && usage > limit) throw new TaskService.Conflict("TENANT_QUOTA_"+name());
        }
    }
    enum Role {
        TENANT_ADMIN, TENANT_MEMBER, FILE_USER, FILE_DOWNLOADER, FILE_MANAGER, TENANT_VIEWER(TASK_READ, CONNECTION_READ),
        TASK_OPERATOR(TASK_CONTROL), DATA_READER(WORKSPACE_READ), DATA_WRITER(WORKSPACE_WRITE_SUBMIT),
        CHANGE_APPROVER(WORKSPACE_WRITE_APPROVE), DATA_EXECUTOR(WORKSPACE_WRITE_DIRECT),
        DATA_DEVELOPER(TASK_CREATE, CONNECTION_USE, WORKSPACE_READ),
        TASK_CREATOR(TASK_CREATE), CONNECTION_CREATOR(CONNECTION_CREATE),
        CONNECTION_ADMIN(CONNECTION_CREATE, CONNECTION_READ, CONNECTION_CONFIGURE, CONNECTION_TEST,
                CONNECTION_CONTROL, CONNECTION_CREDENTIAL_ROTATE, CONNECTION_ARCHIVE),
        TENANT_AUDITOR(AUDIT_READ);

        final List<AccountGrants.Permission> permissions;
        Role(AccountGrants.Permission... permissions) { this.permissions = List.of(permissions); }
    }

    static final List<Role> BUSINESS_ROLES = List.of(Role.TENANT_ADMIN,Role.DATA_DEVELOPER,Role.TASK_OPERATOR,
            Role.TENANT_VIEWER,Role.CHANGE_APPROVER,Role.TENANT_AUDITOR);

    static List<Role> templates(AccountDirectory.State state) {
        return state.formatVersion == AccountDirectory.TENANT_FORMAT ? BUSINESS_ROLES : List.of(Role.values());
    }

    private static final Map<String,List<Permission>> TEMPLATES = new TreeMap<>();
    static final Set<Permission> ASSIGNABLE;
    static {
        var permissions = EnumSet.noneOf(Permission.class);
        for (var role : Role.values()) {
            TEMPLATES.put(role.name(),role.permissions);
            permissions.addAll(role.permissions);
        }
        ASSIGNABLE = Collections.unmodifiableSet(permissions);
    }

    record RoleScope(Set<String> files, List<AccountGrants.Grant> grants) {
        RoleScope {
            grants = AccountGrants.validated(grants);
            if (files == null || !FILE_ROLES.containsAll(files) || files.isEmpty() && grants.isEmpty()
                    || grants.stream().anyMatch(g -> g.scope()!=AccountGrants.Scope.SELECTED || !ASSIGNABLE.contains(g.permission())))
                throw invalid();
            files = Collections.unmodifiableSet(new TreeSet<>(files));
        }

        boolean coveredBy(Set<String> allowedFiles, Map<Permission,Set<String>> choices) {
            return allowedFiles.containsAll(files) && grants.stream().allMatch(g ->
                    choices.getOrDefault(g.permission(),Set.of()).containsAll(g.resourceIds()));
        }
    }

    record Tenant(String name, Status status, Set<Login> loginMethods, Map<String,Set<String>> members,
                  Map<String,Set<Permission>> customRoles,
                  Map<String,List<AccountGrants.Grant>> selectedGrants, long version,
                  @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_EMPTY)
                  Map<Quota,Long> quotas,
                  @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_EMPTY)
                  Map<String,RoleScope> roleScopes) {
        Tenant(String name, Status status, Set<Login> loginMethods, Map<String,Set<String>> members,
               Map<String,Set<Permission>> customRoles, Map<String,List<AccountGrants.Grant>> selectedGrants,
               long version, Map<Quota,Long> quotas) {
            this(name,status,loginMethods,members,customRoles,selectedGrants,version,quotas,Map.of());
        }

        Tenant(String name, Status status, Set<Login> loginMethods, Map<String,Set<String>> members,
               Map<String,Set<Permission>> customRoles, Map<String,List<AccountGrants.Grant>> selectedGrants, long version) {
            this(name,status,loginMethods,members,customRoles,selectedGrants,version,Map.of());
        }

        private void checkCount(Quota quota, TenantOwnership owners, String id, TenantOwnership.Kind kind) {
            if (quotas.containsKey(quota))
                quota.check(quotas.get(quota),owners.restrict(id,kind,AccountGrants.ResourceScope.ALL).ids().size());
        }

        Tenant {
            quotas = quotas == null || quotas.isEmpty() ? Map.of() : Collections.unmodifiableMap(new EnumMap<>(quotas));
            for (long limit : quotas.values()) if (limit < 0 || limit > 9007199254740991L) throw invalid();
            if (version < 0 || name == null || !AccountGrants.validName(name) || !name.equals(name.strip()) || status == null
                    || loginMethods == null || loginMethods.isEmpty() || members == null || members.isEmpty())
                throw invalid();
            loginMethods = Collections.unmodifiableSet(EnumSet.copyOf(loginMethods));
            roleScopes = roleScopes == null ? Map.of() : Collections.unmodifiableMap(new TreeMap<>(roleScopes));
            var scopes = roleScopes;
            var definitions = new TreeMap<String,Set<Permission>>();
            if (customRoles != null) {
                if (customRoles.size() > 64) throw invalid();
                customRoles.forEach((id, permissions) -> {
                    if (!validId(id) || permissions == null || permissions.isEmpty() && !scopes.containsKey(id)
                            || !ASSIGNABLE.containsAll(permissions)) throw invalid();
                    definitions.put(id,permissions.isEmpty() ? Set.of() : Collections.unmodifiableSet(EnumSet.copyOf(permissions)));
                });
            }
            for (var entry : scopes.entrySet()) {
                var whole = definitions.get(entry.getKey());
                if (whole == null || entry.getValue() == null ||
                        entry.getValue().grants.stream().anyMatch(g -> whole.contains(g.permission()))) throw invalid();
            }
            customRoles = Collections.unmodifiableMap(definitions);
            var copy = new TreeMap<String,Set<String>>();
            members.forEach((id, roles) -> {
                if (!AccountDirectory.id(id) || roles == null || roles.isEmpty()) throw invalid();
                for (String role : roles)
                    if (!TEMPLATES.containsKey(role) && !definitions.containsKey(role)) throw invalid();
                copy.put(id, Collections.unmodifiableSet(new TreeSet<>(roles)));
            });
            members = Collections.unmodifiableMap(copy);
            var grants = new TreeMap<String,List<AccountGrants.Grant>>();
            if (selectedGrants != null) selectedGrants.forEach((user, rows) -> {
                if (!copy.getOrDefault(user,Set.of()).contains(Role.TENANT_MEMBER.name()) || rows.isEmpty()) throw invalid();
                grants.put(user,AccountGrants.validated(rows));
            });
            selectedGrants = Collections.unmodifiableMap(grants);
        }

        Set<String> filesFor(String user) {
            var files = new TreeSet<String>();
            for (String role : members.getOrDefault(user,Set.of())) {
                if (FILE_ROLES.contains(role)) files.add(role);
                if (roleScopes.containsKey(role)) files.addAll(roleScopes.get(role).files);
            }
            return files;
        }

        List<AccountGrants.Grant> grantsFor(String user) {
            var grants = new ArrayList<>(selectedGrants.getOrDefault(user,List.of()));
            for (String role : members.getOrDefault(user,Set.of()))
                if (roleScopes.containsKey(role)) grants.addAll(roleScopes.get(role).grants);
            return List.copyOf(grants);
        }

        Collection<Permission> rolePermissions(String role) {
            return customRoles.containsKey(role) ? customRoles.get(role) : TEMPLATES.get(role);
        }

        Set<Permission> assignablePermissions(String actor,int formatVersion) {
            var allowed = EnumSet.noneOf(Permission.class);
            allowed.addAll(permissions(actor));
            if (formatVersion == AccountDirectory.TENANT_FORMAT && members.getOrDefault(actor,Set.of()).contains("TENANT_ADMIN"))
                allowed.add(WORKSPACE_WRITE_APPROVE);
            return allowed;
        }

        Set<String> assignableFiles(String actor,int formatVersion) {
            return formatVersion == AccountDirectory.TENANT_FORMAT && members.getOrDefault(actor,Set.of()).contains("TENANT_ADMIN")
                    ? FILE_ROLES : filesFor(actor);
        }

        boolean delegable(String role, Set<Permission> allowed, int formatVersion) {
            // Delegate whole business templates only. Their permissions cannot be repackaged in custom roles.
            if (formatVersion == AccountDirectory.TENANT_FORMAT && switch (role) {
                case "TENANT_VIEWER", "TASK_OPERATOR", "DATA_DEVELOPER", "TENANT_AUDITOR" -> true;
                default -> false;
            }) return true;
            if (formatVersion == AccountDirectory.TENANT_FORMAT && FILE_ROLES.contains(role)) return true;
            return (!rolePermissions(role).isEmpty() || roleScopes.containsKey(role)) && allowed.containsAll(rolePermissions(role));
        }

        Set<Permission> permissions(String user) {
            var permissions = EnumSet.noneOf(Permission.class);
            for (String role : members.getOrDefault(user,Set.of()))
                permissions.addAll(rolePermissions(role));
            return Collections.unmodifiableSet(permissions);
        }
    }

    static void validate(AccountDirectory.State state) {
        if (state.tenants == null || state.tenants.size() > 128 || state.tenantOwners == null) throw invalid();
        var owners = new TenantOwnership(state.tenantOwners);
        for (var entry : state.tenantOwners) if (!state.tenants.containsKey(entry.tenant())) throw invalid();
        state.tenants.forEach((id, tenant) -> {
            if (!validId(id) || tenant == null) throw invalid();
            if (!tenant.quotas.isEmpty()) {
                Quota.MEMBERS.check(tenant.quotas.get(Quota.MEMBERS),tenant.members.size());
                tenant.checkCount(Quota.CONNECTIONS,owners,id,TenantOwnership.Kind.CONNECTION);
                tenant.checkCount(Quota.FILES,owners,id,TenantOwnership.Kind.FILE);
                tenant.checkCount(Quota.TASKS,owners,id,TenantOwnership.Kind.TASK);
            }
            if (state.formatVersion != AccountDirectory.TENANT_FORMAT && !tenant.roleScopes.isEmpty()) throw invalid();
            var allRows = new ArrayList<>(tenant.selectedGrants.values());
            tenant.roleScopes.values().forEach(scope -> allRows.add(scope.grants));
            for (var rows : allRows) for (var grant : rows) {
                if (grant.scope() != AccountGrants.Scope.SELECTED || !ASSIGNABLE.contains(grant.permission())) throw invalid();
                var kind = grant.permission() == TASK_READ || grant.permission() == TASK_CONTROL
                        ? TenantOwnership.Kind.TASK : TenantOwnership.Kind.CONNECTION;
                for (String resource : grant.resourceIds()) if (!owners.owns(id,kind,resource)) throw invalid();
            }
            if (state.formatVersion == AccountDirectory.TENANT_FORMAT)
                for (var roles : tenant.members.values()) for (var role : roles)
                    if (!role.equals(Role.TENANT_MEMBER.name()) && !FILE_ROLES.contains(role)
                            && !tenant.customRoles.containsKey(role) && !BUSINESS_ROLES.contains(Role.valueOf(role))) throw invalid();
            if (tenant.status == Status.ARCHIVED) return;
            boolean admin = false;
            for (var entry : tenant.members.entrySet()) {
                var user = state.users.get(entry.getKey());
                if (user == null || user.deleted) throw new TaskService.Conflict("TENANT_MEMBER_UNKNOWN");
                if (user.enabled && entry.getValue().contains(Role.TENANT_ADMIN.name())
                        && tenant.loginMethods.stream().anyMatch(login -> login.hasCredential(user))) admin = true;
            }
            if (!admin) throw new TaskService.Conflict("TENANT_LAST_ADMIN");
        });
    }

    static boolean validId(String id) {
        return id != null && id.matches("[a-z0-9][a-z0-9_-]{0,63}");
    }

    static Tenant administrator(AccountDirectory.State state, String id, String actor, Login login) {
        var member = membership(state,actor,login,id);
        if (member == null || !member.administers())
            throw new SecurityException("FORBIDDEN");
        return state.tenants.get(id);
    }

    // A tenant administrator's operational privileges are not blanket delegation rights.
    private static final Set<Permission> RESOURCE_DEFAULTS = EnumSet.of(
            TASK_READ,TASK_CONTROL,CONNECTION_READ,WORKSPACE_READ,WORKSPACE_WRITE_SUBMIT);

    static Map<Permission,Set<String>> resourceChoices(AccountDirectory.State state, String id, String actor) {
        if (state.formatVersion != AccountDirectory.TENANT_FORMAT) return Map.of();
        var tenant = state.tenants.get(id);
        var explicit = tenant.assignablePermissions(actor,state.formatVersion);
        var selected = new AccountGrants.Effective(tenant.grantsFor(actor));
        var owners = new TenantOwnership(state.tenantOwners);
        var choices = new EnumMap<Permission,Set<String>>(Permission.class);
        for (var permission : ASSIGNABLE) {
            if (!permission.scoped()) continue;
            var kind = permission==TASK_READ || permission==TASK_CONTROL
                    ? TenantOwnership.Kind.TASK : TenantOwnership.Kind.CONNECTION;
            var scope = RESOURCE_DEFAULTS.contains(permission) || explicit.contains(permission)
                    ? AccountGrants.ResourceScope.ALL : selected.scope(permission);
            if (!scope.available()) continue;
            var ids = owners.restrict(id,kind,scope).ids();
            if (!ids.isEmpty()) choices.put(permission,new TreeSet<>(ids));
        }
        return choices;
    }

    private static void checkResourceChanges(AccountDirectory.State state, String id, String actor, Tenant prior, Tenant next) {
        if (prior.selectedGrants.equals(next.selectedGrants)) return;
        var choices = resourceChoices(state,id,actor);
        for (String user : next.members.keySet()) {
            var before = new AccountGrants.Effective(prior.selectedGrants.getOrDefault(user,List.of()));
            var after = new AccountGrants.Effective(next.selectedGrants.getOrDefault(user,List.of()));
            for (var permission : ASSIGNABLE) {
                var left = before.scope(permission);
                var right = after.scope(permission);
                if (left.equals(right)) continue;
                var allowed = choices.getOrDefault(permission,Set.of());
                if (user.equals(actor) || left.all() || right.all()
                        || left.ids().stream().anyMatch(key -> !right.contains(key) && !allowed.contains(key))
                        || right.ids().stream().anyMatch(key -> !left.contains(key) && !allowed.contains(key)))
                    throw new SecurityException("FORBIDDEN");
            }
        }
    }

    static void save(AccountDirectory.State state, String id, JsonNode body, String actor, boolean delegated) {
        if (!validId(id) || (TenantOwnership.DEFAULT.equals(id) && !state.tenants.containsKey(id)) || !body.path("name").isTextual()
                || !body.path("status").isTextual() || !body.path("members").isObject()) throw invalid();
        var prior = state.tenants.get(id);
        if (prior != null && prior.status == Status.ARCHIVED) throw new TaskService.Conflict("TENANT_ARCHIVED");
        var members = new TreeMap<String,Set<String>>();
        body.path("members").fields().forEachRemaining(e -> {
            if (!e.getValue().isArray()) throw invalid();
            var roles = new TreeSet<String>();
            for (var role : e.getValue()) if (!role.isTextual() || !roles.add(role.textValue())) throw invalid();
            members.put(e.getKey(),roles);
        });
        var custom = new TreeMap<String,Set<Permission>>();
        if (body.has("customRoles")) {
            if (!body.path("customRoles").isObject()) throw invalid();
            body.get("customRoles").fields().forEachRemaining(e -> custom.put(e.getKey(),e.getValue().isArray() && e.getValue().isEmpty() ? Set.of() : values(e.getValue(),Permission.class)));
        } else if (prior != null) custom.putAll(prior.customRoles);
        var scopes = new TreeMap<String,RoleScope>();
        if (body.has("roleScopes")) {
            if (state.formatVersion != AccountDirectory.TENANT_FORMAT || !body.get("roleScopes").isObject()) throw invalid();
            body.get("roleScopes").fields().forEachRemaining(entry -> {
                var row = entry.getValue();
                var files = AccountGrants.strings(row.path("files"),FILE_ROLES.size());
                var grants = AccountGrants.parse(row.path("grants"));
                if (row.size()!=2 || files.size()!=new HashSet<>(files).size() || grants.size()!=row.path("grants").size()
                        || prior == null && !grants.isEmpty()) throw invalid();
                scopes.put(entry.getKey(),new RoleScope(Set.copyOf(files),grants));
            });
        } else if (prior != null) scopes.putAll(prior.roleScopes);
        Status status;
        try { status = Status.valueOf(body.get("status").textValue()); }
        catch (IllegalArgumentException malformed) { throw invalid(); }
        var selected = new TreeMap<String,List<AccountGrants.Grant>>();
        if (body.has("selectedGrants")) {
            var input = body.get("selectedGrants");
            if (delegated && state.formatVersion!=AccountDirectory.TENANT_FORMAT || prior == null || !input.isObject()) throw invalid();
            input.fields().forEachRemaining(entry -> {
                var grants = AccountGrants.parse(entry.getValue());
                if (grants.size() != entry.getValue().size()) throw invalid();
                selected.put(entry.getKey(), grants);
            });
            if (!prior.selectedGrants.getOrDefault(actor,List.of()).containsAll(selected.getOrDefault(actor,List.of())))
                throw new TaskService.Conflict("TENANT_SELF_GRANT");
        } else if (prior != null) prior.selectedGrants.forEach((user, grants) -> {
            if (members.getOrDefault(user,Set.of()).contains(Role.TENANT_MEMBER.name())) selected.put(user,grants);
        });
        var quotas = new EnumMap<Quota,Long>(Quota.class);
        if (body.has("quotas")) {
            if (delegated || !body.get("quotas").isObject()) throw invalid();
            body.get("quotas").fields().forEachRemaining(entry -> {
                var value = entry.getValue();
                if (!value.isIntegralNumber() || !value.canConvertToLong()) throw invalid();
                try { quotas.put(Quota.valueOf(entry.getKey()),value.longValue()); }
                catch (IllegalArgumentException malformed) { throw invalid(); }
            });
        } else if (prior != null) quotas.putAll(prior.quotas);
        var next = new Tenant(body.get("name").textValue(),status,values(body.path("loginMethods"),Login.class),
                members,custom,selected,prior == null ? 1 : Math.incrementExact(prior.version),quotas,scopes);
        if (prior == null && status != Status.ACTIVE) throw invalid();
        if (status == Status.ARCHIVED && (prior.status != Status.SUSPENDED || !prior.selectedGrants.equals(next.selectedGrants) || !prior.quotas.equals(next.quotas) || !prior.members.equals(next.members)
                || !prior.roleScopes.equals(next.roleScopes) || !prior.customRoles.equals(next.customRoles) || !prior.name.equals(next.name) || !prior.loginMethods.equals(next.loginMethods))) throw invalid();
        // Bootstrap may designate the creator as administrator, never grant them data roles.
        var allowed = prior == null ? Set.of(Role.TENANT_ADMIN.name()) : prior.members.getOrDefault(actor, Set.of());
        if (!allowed.containsAll(next.members.getOrDefault(actor, Set.of()))
                || prior != null && !prior.permissions(actor).containsAll(next.permissions(actor)))
            throw new TaskService.Conflict("TENANT_SELF_GRANT");
        if (prior != null) {
            var old = new AccountGrants.Effective(prior.grantsFor(actor));
            if (!prior.filesFor(actor).containsAll(next.filesFor(actor)) || next.grantsFor(actor).stream()
                    .anyMatch(g -> !old.scope(g.permission()).ids().containsAll(g.resourceIds())))
                throw new TaskService.Conflict("TENANT_SELF_GRANT");
        }
        if (state.formatVersion == AccountDirectory.TENANT_FORMAT && !body.path("confirmed").booleanValue()) {
            for (var user : next.members.keySet()) {
                if (next.members.get(user).contains(Role.TENANT_ADMIN.name())
                        && (prior == null || !prior.members.getOrDefault(user,Set.of()).contains(Role.TENANT_ADMIN.name())))
                    throw new TaskService.Conflict("TENANT_SENSITIVE_CONFIRMATION_REQUIRED");
                for (var permission : List.of(WORKSPACE_WRITE_DIRECT,WORKSPACE_WRITE_APPROVE)) {
                    if (prior != null && prior.permissions(user).contains(permission)) continue;
                    var before = prior == null ? AccountGrants.ResourceScope.EMPTY :
                            new AccountGrants.Effective(prior.grantsFor(user)).scope(permission);
                    if (next.permissions(user).contains(permission) || next.grantsFor(user).stream()
                            .anyMatch(g -> g.permission() == permission && !before.ids().containsAll(g.resourceIds())))
                        throw new TaskService.Conflict("TENANT_SENSITIVE_CONFIRMATION_REQUIRED");
                }
            }
        }
        if (delegated) {
            // Invitations, administrator changes and lifecycle transitions stay in the platform directory.
            if (prior == null || !prior.members.getOrDefault(actor,Set.of()).contains("TENANT_ADMIN")
                    || status != Status.ACTIVE || !prior.members.keySet().equals(next.members.keySet()))
                throw new SecurityException("FORBIDDEN");
            checkResourceChanges(state,id,actor,prior,next);
            var assignable = prior.assignablePermissions(actor,state.formatVersion);
            var resources = resourceChoices(state,id,actor);
            var files = prior.assignableFiles(actor,state.formatVersion);
            java.util.function.Predicate<RoleScope> covered = scope -> scope == null || scope.coveredBy(files,resources);
            for (String user : next.members.keySet()) {
                var before = prior.members.get(user);
                var after = next.members.get(user);
                for (String role : before)
                    if (!after.contains(role) && (!covered.test(prior.roleScopes.get(role)) || !prior.delegable(role,assignable,state.formatVersion))) throw new SecurityException("FORBIDDEN");
                for (String role : after)
                    if (!before.contains(role) && (!covered.test(next.roleScopes.get(role)) || !next.delegable(role,assignable,state.formatVersion))
                            && !(Role.TENANT_MEMBER.name().equals(role) && next.selectedGrants.containsKey(user)))
                        throw new SecurityException("FORBIDDEN");
            }
            var definitions = new HashSet<>(prior.customRoles.keySet());
            definitions.addAll(next.customRoles.keySet());
            for (String role : definitions) {
                var before = prior.customRoles.getOrDefault(role,Set.of());
                var after = next.customRoles.getOrDefault(role,Set.of());
                if ((!before.equals(after) || !Objects.equals(prior.roleScopes.get(role),next.roleScopes.get(role)))
                        && (!assignable.containsAll(before) || !assignable.containsAll(after)
                            || !covered.test(prior.roleScopes.get(role)) || !covered.test(next.roleScopes.get(role))))
                    throw new SecurityException("FORBIDDEN");
            }
        }
        state.tenants.put(id,next);
    }

    private static <E extends Enum<E>> Set<E> values(JsonNode array, Class<E> type) {
        if (!array.isArray() || array.isEmpty()) throw invalid();
        var result = EnumSet.noneOf(type);
        for (var value : array) {
            if (!value.isTextual()) throw invalid();
            try { if (!result.add(Enum.valueOf(type,value.textValue()))) throw invalid(); }
            catch (IllegalArgumentException malformed) { throw invalid(); }
        }
        return result;
    }

    record Membership(String id, String name, Set<String> roles, Set<Permission> permissions,
                      List<AccountGrants.Grant> selectedGrants) {
        AccountGrants.Effective grants() {
            var grants = new ArrayList<>(selectedGrants);
            for (var permission : permissions)
                grants.add(new AccountGrants.Grant(permission,AccountGrants.Scope.ALL,List.of()));
            return new AccountGrants.Effective(grants);
        }

        boolean administers() { return roles.contains(Role.TENANT_ADMIN.name()); }

        List<String> fileRoles() {
            return roles.stream().filter(FILE_ROLES::contains).toList();
        }

        AccessControl.Principal.TenantTasks tasks(TenantOwnership owners) {
            var scoped = new AccountGrants.Effective(selectedGrants);
            var control = permissions.contains(TASK_CONTROL) ? AccountGrants.ResourceScope.ALL : scoped.scope(TASK_CONTROL);
            var read = permissions.contains(TASK_READ) ? AccountGrants.ResourceScope.ALL : scoped.scope(TASK_READ);
            return new AccessControl.Principal.TenantTasks(owners.restrict(id,TenantOwnership.Kind.TASK,read.union(control)),
                    owners.restrict(id,TenantOwnership.Kind.TASK,control));
        }
    }

    record SessionScope(String tenant, Login login, String revision) {}

    record ConnectionAccess(String tenant, TenantOwnership owners, String accountKey,
                            AccountGrants.Effective platform, AccountGrants.Effective selected,
                            Set<Permission> permissions, Set<String> roles) {
        boolean administrator() { return roles.contains(Role.TENANT_ADMIN.name()); }
        boolean useFiles() { return administrator() || roles.contains(Role.FILE_USER.name()); }

        boolean canUseTrust(ConnectionRegistry.Definition entry) {
            return entry.trustSelections().allMatch(ref -> useFiles() && owners.owns(tenant,TenantOwnership.Kind.FILE,ref.id()));
        }

        boolean canBind(ConnectionRegistry.Definition entry) {
            return allows(entry,CONNECTION_USE) && canUseTrust(entry);
        }

        boolean canList(ConnectionRegistry.Definition entry) {
            return owns(entry.id()) && ownsTrust(entry) && (roles.contains(Role.TENANT_ADMIN.name())
                    || allows(entry,CONNECTION_READ) || allows(entry,CONNECTION_TEST) || allows(entry,CONNECTION_ARCHIVE)
                    || allows(entry,CONNECTION_CREDENTIAL_ROTATE) || allows(entry,CONNECTION_CONTROL) || allows(entry,CONNECTION_CONFIGURE));
        }

        AccountGrants.ResourceScope queryScope(Permission permission) {
            var scope = platform.scope(permission);
            if (!permissions.contains(permission)) scope = scope.intersect(selected.scope(permission));
            return owners.restrict(tenant,TenantOwnership.Kind.CONNECTION,scope);
        }

        ConnectionQueryProfiles.ReaderAccess reader(String actor) {
            return new ConnectionQueryProfiles.ReaderAccess(actor,null,queryScope(WORKSPACE_READ),
                    queryScope(WORKSPACE_WRITE_SUBMIT).union(queryScope(WORKSPACE_WRITE_DIRECT)),this);
        }

        boolean canCreate() {
            return permissions.contains(CONNECTION_CREATE) && platform.allows(CONNECTION_CREATE);
        }

        boolean owns(String id) {
            return owners.owns(tenant,TenantOwnership.Kind.CONNECTION,id);
        }

        boolean allows(ConnectionRegistry.Definition entry, Permission permission) {
            if (permission == CONNECTION_TEST && !canUseTrust(entry)) return false;
            if (!owns(entry.id())) return false;
            boolean creator = CREATOR_PERMISSIONS.contains(permission)
                    && entry.creatorAccess() != null && entry.creatorAccess().belongsTo(accountKey);
            if (creator && canCreate()) return true;
            return (permissions.contains(permission) || selected.scope(permission).contains(entry.id()))
                    && (platform.scope(permission).contains(entry.id()) || creator);
        }

        boolean ownsTrust(ConnectionRegistry.Definition entry) {
            return entry.trustSelections().allMatch(ref -> owners.owns(tenant,TenantOwnership.Kind.FILE,ref.id()));
        }
    }

    static Membership membership(AccountDirectory.State state, String userId, Login login, String id) {
        var user = state.users.get(userId);
        var tenant = state.tenants.get(id);
        if (login == null || user == null || user.deleted || !user.enabled || tenant == null
                || tenant.status != Status.ACTIVE || !tenant.loginMethods.contains(login)) return null;
        var roles = tenant.members.get(userId);
        if (roles == null) return null;
        var permissions = tenant.permissions(userId);
        var effectiveRoles = new TreeSet<>(roles);
        effectiveRoles.addAll(tenant.filesFor(userId));
        if (state.formatVersion == AccountDirectory.TENANT_FORMAT && roles.contains(Role.TENANT_ADMIN.name())) {
            // Management rights apply only to this membership. They do not become explicit grants.
            var effective = EnumSet.of(TASK_READ,TASK_CONTROL,TASK_CREATE,CONNECTION_USE,AUDIT_READ,WORKSPACE_READ,
                    WORKSPACE_WRITE_SUBMIT,WORKSPACE_WRITE_DIRECT,WORKSPACE_WRITE_APPROVE);
            effective.addAll(Role.CONNECTION_ADMIN.permissions);
            effective.addAll(permissions);
            permissions = Collections.unmodifiableSet(effective);
            effectiveRoles.addAll(FILE_ROLES);
        }
        return new Membership(id,tenant.name,Collections.unmodifiableSet(effectiveRoles),permissions,tenant.grantsFor(userId));
    }

    static List<Membership> choices(AccountDirectory.State state, String userId, Login login) {
        return state.tenants.keySet().stream().map(id -> membership(state,userId,login,id))
                .filter(Objects::nonNull).toList();
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("TENANT_INVALID");
    }
}
