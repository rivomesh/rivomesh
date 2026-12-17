package io.github.rivomesh.platform;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonSetter;
import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.Model;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.*;

/** Versioned local identities. Only token digests are durable; callers retain newly issued tokens. */
final class AccountDirectory {
    static final int MAX_USERS=200,MAX_RECEIPTS=500,MAX_WORKSPACE_ROLES=64, MAX_TASK_ROLES=64, MAX_TASK_ROLE_TASKS=200;
    private static final int MAX_REVOKED_ORGANIZATION_IDENTITIES = 10_000;
    static final int LEGACY_FORMAT = 1, CANONICAL_FORMAT = 2, TENANT_FORMAT = 3;
    static final Set<PlatformConfig.Role> PLATFORM_ROLES = EnumSet.of(PlatformConfig.Role.ADMIN,PlatformConfig.Role.AUDITOR,PlatformConfig.Role.MEMBER);
    static final String RECOVER_ORGANIZATION_LOGIN = "RECOVER_ORGANIZATION_LOGIN";
    private static final Set<String> PERMISSION_EDITS = Set.of(TenantDirectory.SAVE, TenantDirectory.SETTINGS, "ROLE_SAVE", "ROLE_DELETE", "DIRECT_GRANTS_SAVE", "MEMBERSHIPS_SAVE","SYSTEM_MEMBERS_SAVE",
            "WORKSPACE_ROLE_SAVE", "WORKSPACE_ROLE_DELETE", "TASK_ROLE_SAVE", "TASK_ROLE_DELETE");

    static boolean changesAccountCredentials(State state, String action, String subject, JsonNode body) {
        return switch (action) {
            case "TOKEN", "PASSWORD", "DELETE", "EXTERNAL_BIND", "EXTERNAL_REVOKE" -> true;
            case "UPDATE" -> state.users.containsKey(subject) && body.path("enabled").isBoolean()
                    && state.users.get(subject).enabled != body.path("enabled").booleanValue();
            default -> false;
        };
    }

    static boolean preservesBrowserSessions(State state, String action, String subject, JsonNode body) {
        if (PERMISSION_EDITS.contains(action)) return true;
        if (!"UPDATE".equals(action) || subject == null || body == null || !body.path("enabled").isBoolean()) return false;
        var previous = state.users.get(subject);
        return previous != null && previous.enabled == body.path("enabled").booleanValue();
    }

    record WorkspaceRole(String connectionId, List<String> members) {
        WorkspaceRole {
            if (connectionId == null || !connectionId.matches("[a-z0-9][a-z0-9._-]{0,63}") || members == null
                    || members.size() > MAX_USERS || members.stream().anyMatch(member -> !id(member))
                    || new HashSet<>(members).size() != members.size())
                throw new IllegalArgumentException("WORKSPACE_ROLE_INVALID");
            members = members.stream().sorted().toList();
        }
    }
    enum TaskPermission { READ, CONTROL }

    record TaskRole(List<String> taskIds, TaskPermission permission, List<String> members) {
        TaskRole {
            if (taskIds == null || taskIds.isEmpty() || taskIds.size() > MAX_TASK_ROLE_TASKS || permission == null
                    || taskIds.stream().anyMatch(task -> !taskId(task)) || new HashSet<>(taskIds).size() != taskIds.size()
                    || members == null || members.size() > MAX_USERS || members.stream().anyMatch(member -> !id(member))
                    || new HashSet<>(members).size() != members.size())
                throw new IllegalArgumentException("TASK_ROLE_INVALID");
            taskIds = taskIds.stream().sorted().toList();
            members = members.stream().sorted().toList();
        }
    }
    public static final class User {
        public String id,tokenHash,updatedAt;
        @JsonInclude(JsonInclude.Include.NON_NULL)
        public String displayName;
        @JsonInclude(JsonInclude.Include.NON_DEFAULT)
        public boolean organizationNameOverride;
        @JsonInclude(JsonInclude.Include.NON_EMPTY)
        public List<AccountGrants.Grant> grants = List.of();
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String passwordVerifier;
        @JsonInclude(JsonInclude.Include.NON_NULL)
        public String credentialRevision;
        // Keep the privileged projection for old directories and credential consumers.
        public PlatformConfig.Role role;
        @JsonInclude(JsonInclude.Include.NON_EMPTY)
        public List<PlatformConfig.Role> systemRoles = List.of();

        List<PlatformConfig.Role> assignedRoles() {
            return systemRoles.isEmpty() ? List.of(role.effective()) : systemRoles;
        }

        void assign(Collection<PlatformConfig.Role> roles) {
            if (!PLATFORM_ROLES.containsAll(roles)) throw AccountGrants.invalid();
            systemRoles = roles.isEmpty() ? List.of(PlatformConfig.Role.MEMBER) : roles.stream().distinct().sorted().toList();
            role = projection(systemRoles);
        }

        public boolean enabled=true,deleted;
        public List<String> taskIds;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public List<String> nodeIds;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public ExternalIdentity externalIdentity;
        @JsonInclude(JsonInclude.Include.NON_NULL)
        @com.fasterxml.jackson.annotation.JsonAlias("deletedOrganizationIdentity")
        public ExternalIdentity revokedOrganizationIdentity;
        @JsonInclude(JsonInclude.Include.NON_NULL)
        public String organizationEnrolledAt;
    }
    record ExternalIdentity(String issuer,String subjectSha256){
        ExternalIdentity{
            if(!OidcBrowserLogin.validIssuer(issuer)||subjectSha256==null||!subjectSha256.matches("[a-f0-9]{64}"))
                throw new IllegalArgumentException("ACCOUNT_EXTERNAL_IDENTITY_INVALID");
        }
        static ExternalIdentity of(String issuer,String subject){
            if(!OidcBrowserLogin.validSubject(subject))
                throw new IllegalArgumentException("ACCOUNT_EXTERNAL_IDENTITY_INVALID");
            return new ExternalIdentity(issuer,hash(subject));
        }

        String bindingDigest() { return hash(issuer + "\n" + subjectSha256); }
    }
    public static final class Receipt {public String signature,actorId,userId,action;}
    public static final class State {
        public int formatVersion = LEGACY_FORMAT;
        public String identity,revision;
        @JsonInclude(JsonInclude.Include.NON_NULL)
        public String browserSecurityRevision;
        String browserRevision() { return browserSecurityRevision == null ? revision : browserSecurityRevision; }
        String browserRevision(User user) {
            return user.credentialRevision == null ? browserRevision()
                    : hash("browser-credential-v1\n" + browserRevision() + "\n" + user.id + "\n" + user.credentialRevision);
        }
        public long version;
        public boolean managed;
        @JsonInclude(JsonInclude.Include.NON_EMPTY)
        public Map<String,TenantDirectory.Tenant> tenants = new TreeMap<>();
        @JsonInclude(JsonInclude.Include.NON_EMPTY)
        public List<TenantOwnership.Assignment> tenantOwners = List.of();
        public Map<String,User> users=new LinkedHashMap<>();
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_EMPTY)
        public Map<String,WorkspaceRole> workspaceRoles=new LinkedHashMap<>();
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_EMPTY)
        public Map<String,TaskRole> taskRoles=new LinkedHashMap<>();
        @JsonInclude(JsonInclude.Include.NON_EMPTY)
        public Map<String,AccountGrants.Role> roles = new LinkedHashMap<>();
        public Map<String,Receipt> requests=new LinkedHashMap<>();
        @JsonInclude(JsonInclude.Include.NON_EMPTY)
        public Set<String> revokedOrganizationIdentities = new TreeSet<>();
        @JsonInclude(JsonInclude.Include.NON_EMPTY)
        public Map<String, ImportedAccountRole> importedRoles = new LinkedHashMap<>();

        // Absent fields and explicitly reintroduced empty objects must be distinguishable on restore.
        private boolean oldRoleFieldsPresent;

        @JsonSetter("workspaceRoles")
        void readWorkspaceRoles(Map<String,WorkspaceRole> roles) {
            oldRoleFieldsPresent = true;
            workspaceRoles = roles;
        }

        @JsonSetter("taskRoles")
        void readTaskRoles(Map<String,TaskRole> roles) {
            oldRoleFieldsPresent = true;
            taskRoles = roles;
        }

        @JsonSetter("importedRoles")
        void readImportedRoles(Map<String,ImportedAccountRole> roles) {
            oldRoleFieldsPresent = true;
            importedRoles = roles;
        }

        Map<String, WorkspaceRole> workspaceRoles() {
            if (formatVersion == LEGACY_FORMAT) return workspaceRoles;
            var result = new LinkedHashMap<String, WorkspaceRole>();
            for (var role : importedRoles.values())
                if (role.kind() == ImportedAccountRole.Kind.WORKSPACE) result.put(role.id(), role.workspace());
            return result;
        }

        Map<String, TaskRole> taskRoles() {
            if (formatVersion == LEGACY_FORMAT) return taskRoles;
            var result = new LinkedHashMap<String, TaskRole>();
            for (var role : importedRoles.values())
                if (role.kind() == ImportedAccountRole.Kind.TASK) result.put(role.id(), role.task());
            return result;
        }

        boolean needsRoleMigration() {
            return !workspaceRoles.isEmpty() || !taskRoles.isEmpty() || !importedRoles.isEmpty()
                    || users.values().stream().anyMatch(user -> user.role.retired());
        }

        boolean requiresRoleDirectoryMigration() {
            return formatVersion == LEGACY_FORMAT || oldRoleFieldsPresent || needsRoleMigration();
        }

        Map<String, AccountGrants.Role> unifiedRoles() {
            if (workspaceRoles.isEmpty() && taskRoles.isEmpty() && importedRoles.isEmpty()) return roles;
            var previous = new TreeMap<String, ImportedAccountRole>(importedRoles);
            workspaceRoles.forEach((id, role) -> previous.put("WORKSPACE/" + id, ImportedAccountRole.of(id, role)));
            taskRoles.forEach((id, role) -> previous.put("TASK/" + id, ImportedAccountRole.of(id, role)));
            var unified = new LinkedHashMap<>(roles);
            var reserved = new HashSet<>(roles.keySet());
            previous.values().forEach(role -> reserved.add(role.id()));
            for (var entry : previous.entrySet()) {
                var role = entry.getValue();
                String id = role.id();
                if (unified.containsKey(id)) {
                    int suffix = 0;
                    do {
                        id = "imported-" + hash(entry.getKey() + ":" + suffix++).substring(0, 20);
                    } while (reserved.contains(id));
                    reserved.add(id);
                }
                unified.put(id, role.unified());
            }
            return unified;
        }

        void migrateRoles() {
            roles = new LinkedHashMap<>(unifiedRoles());
            workspaceRoles.clear();
            taskRoles.clear();
            importedRoles.clear();
            oldRoleFieldsPresent = false;
            for (var user : users.values()) {
                if (!user.role.retired()) continue;
                user.role = PlatformConfig.Role.MEMBER;
                user.taskIds = null;
            }
            formatVersion = CANONICAL_FORMAT;
        }
    }
    static final class Change {State state;AuditStore.Event audit;String userId;boolean replayed;}
    private AccountDirectory(){}
    static String hash(String value){return AuditStore.hash(value);}
    static String tokenHash(String token,boolean managed){
        if(token==null||token.length()>(4096)||token.length()<(managed?32:24)||!token.chars().allMatch(c->c>=33&&c<=126)||token.contains("${"))throw new IllegalArgumentException("ACCOUNT_TOKEN_INVALID");return hash(token);
    }
    static State configured(PlatformConfig config){
        State s=new State();
        s.formatVersion = CANONICAL_FORMAT;
        if(config.authToken!=null)add(s,"legacy-admin",PlatformConfig.Role.ADMIN,config.authToken,null);
        for(PlatformConfig.User user:config.users)add(s,user.id,user.role,user.token,user.taskIds);
        s.revision=hash(encode(s.users));return s;
    }
    private static void add(State s,String id,PlatformConfig.Role role,String token,List<String> tasks){User u=new User();u.id=id;u.role=role;u.tokenHash=tokenHash(token,false);u.taskIds=tasks==null?null:new ArrayList<>(tasks);s.users.put(id,u);}
    private static String encode(Object value){try{return Model.JSON.writeValueAsString(value);}catch(Exception invalid){throw new IllegalArgumentException("ACCOUNT_STATE_INVALID");}}
    static AccessControl.Principal authenticate(State s,String header){
        if(header==null||!header.startsWith("Bearer ")||header.length()>4103)return null;
        byte[] requested=hash(header.substring(7)).getBytes(StandardCharsets.US_ASCII);AccessControl.Principal found=null;
        for(User u:s.users.values())if(u.tokenHash!=null&&MessageDigest.isEqual(u.tokenHash.getBytes(StandardCharsets.US_ASCII),requested)&&u.enabled&&!u.deleted)found=principal(s,u);
        return found;
    }
    static State initialPasswordAdmin(String id, String password) {
        if (!id(id)) throw new IllegalArgumentException("ACCOUNT_ID_INVALID");
        State state = new State();
        state.formatVersion = CANONICAL_FORMAT;
        state.managed = true;
        state.identity = UUID.randomUUID().toString();
        state.revision = UUID.randomUUID().toString();
        state.version = 1;
        User admin = new User();
        admin.id = id;
        admin.role = PlatformConfig.Role.ADMIN;
        admin.passwordVerifier = PasswordCredential.create(password);
        admin.updatedAt = Instant.now().toString();
        state.users.put(id, admin);
        validate(state);
        return state;
    }

    static AccessControl.Principal externalPrincipal(State state, ExternalIdentity identity) {
        var user = externalUser(state, identity);
        return user != null && user.enabled && !user.deleted ? principal(state, user) : null;
    }

    private static User externalUser(State state, ExternalIdentity identity) {
        if (!state.managed) return null;
        return state.users.values().stream().filter(user -> identity.equals(user.externalIdentity)).findFirst().orElse(null);
    }

    static Change enrollOrganization(State current, ExternalIdentity identity, String verifiedName) throws java.io.IOException {
        if (!current.managed || externalUser(current, identity) != null
                || current.revokedOrganizationIdentities.contains(identity.bindingDigest())) return null;
        if (current.users.size() >= MAX_USERS) throw new TaskService.Conflict("ACCOUNT_LIMIT");

        var next = Model.JSON.readValue(Model.JSON.writeValueAsBytes(current), State.class);
        var user = new User();
        user.id = "org-" + UUID.randomUUID();
        user.role = PlatformConfig.Role.MEMBER;
        user.externalIdentity = identity;
        if (verifiedName != null && AccountGrants.validName(verifiedName)) user.displayName = verifiedName;
        user.organizationEnrolledAt = Instant.now().toString();
        user.updatedAt = user.organizationEnrolledAt;
        if (next.users.putIfAbsent(user.id, user) != null) throw new TaskService.Conflict("ACCOUNT_EXISTS");
        // An enrollment adds an account without changing the authorization of any existing principal.
        next.version++;
        validate(next);
        var committed = new Change();
        committed.state = next;
        committed.userId = user.id;
        committed.audit = event(next, "EXTERNAL_ENROLL", user.id, principal(next, user));
        return committed;
    }

    static boolean canRefreshOrganizationName(State current, ExternalIdentity identity, String verifiedName) {
        var existing = externalUser(current, identity);
        return existing != null && existing.enabled && !existing.deleted && existing.organizationEnrolledAt != null
                && !existing.organizationNameOverride
                && verifiedName != null && AccountGrants.validName(verifiedName)
                && !identity.subjectSha256().equals(hash(verifiedName))
                && (existing.displayName == null || identity.subjectSha256().equals(hash(existing.displayName)));
    }

    static Change refreshOrganizationName(State current, ExternalIdentity identity, String verifiedName) throws java.io.IOException {
        if (!canRefreshOrganizationName(current, identity, verifiedName)) return null;
        var existing = externalUser(current, identity);
        var next = Model.JSON.readValue(Model.JSON.writeValueAsBytes(current), State.class);
        var user = next.users.get(existing.id);
        user.displayName = verifiedName;
        user.updatedAt = Instant.now().toString();
        next.version++;
        var change = new Change();
        change.state = next;
        change.userId = user.id;
        change.audit = event(next, "EXTERNAL_DISPLAY_NAME", user.id, principal(next, user));
        return change;
    }

    private static PlatformConfig.Role projection(Collection<PlatformConfig.Role> roles) {
        if (roles.contains(PlatformConfig.Role.ADMIN)) return PlatformConfig.Role.ADMIN;
        if (roles.contains(PlatformConfig.Role.AUDITOR)) return PlatformConfig.Role.AUDITOR;
        return PlatformConfig.Role.MEMBER;
    }

    static List<String> systemMembers(State state, String role) {
        var value = PlatformConfig.Role.valueOf(role);
        return state.users.values().stream().filter(u -> !u.deleted && u.assignedRoles().contains(value))
                .map(u -> u.id).sorted().toList();
    }

    private static void systemMembers(State state, String id, JsonNode body) {
        var role = PlatformConfig.Role.valueOf(id);
        if (!PLATFORM_ROLES.contains(role)) throw AccountGrants.invalid();
        var ids = AccountGrants.strings(body.path("members"),MAX_USERS);
        var members = new HashSet<>(ids);
        if (members.size()!=ids.size() || members.stream().anyMatch(key -> !state.users.containsKey(key)
                || state.users.get(key).deleted)) throw AccountGrants.invalid();
        for (var user : state.users.values()) {
            if (user.deleted || members.contains(user.id)==user.assignedRoles().contains(role)) continue;
            var roles = EnumSet.copyOf(user.assignedRoles());
            if (members.contains(user.id)) roles.add(role); else roles.remove(role);
            user.assign(roles);
            user.updatedAt = Instant.now().toString();
        }
    }

    private static void assignSystem(User user, JsonNode body) {
        var names = AccountGrants.strings(body.path("systemRoles"),PLATFORM_ROLES.size());
        if (new HashSet<>(names).size()!=names.size()) throw AccountGrants.invalid();
        try {
            user.assign(names.stream().map(PlatformConfig.Role::valueOf).toList());
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("ACCOUNT_ROLE_INVALID");
        }
        if (body.has("role") && !user.role.name().equals(body.path("role").textValue())) throw AccountGrants.invalid();
    }

    private static void assignCustom(State state, String account, Set<String> managed, JsonNode body) {
        var selected = selectedRoles(body, managed);
        for (String id : managed) state.roles.computeIfPresent(id,
                (key, role) -> role.withMember(account,selected.contains(key)));
    }

    private static Set<String> selectedRoles(JsonNode body, Set<String> available) {
        var requested = AccountGrants.strings(body.path("roleIds"), AccountGrants.MAX_ROLES);
        var selected = new HashSet<>(requested);
        if (selected.size() != requested.size()) throw AccountGrants.invalid();
        if (!available.containsAll(selected)) throw new NoSuchElementException("ACCOUNT_ROLE_NOT_FOUND");
        return selected;
    }

    static final List<String> PLATFORM_ADMIN_PERMISSIONS = List.of("ACCOUNT_ADMIN","ACCOUNT_MEMBERSHIP_MANAGE",
            "SESSION_POLICY_MANAGE","SESSION_REVOKE_ALL","AUDIT_READ","NODE_READ","CONNECTORS_READ","GUIDE_READ");
    private static List<Map<String,Object>> defaultRoles(boolean tenant) {
        return Arrays.stream(PlatformConfig.Role.values()).filter(role -> tenant ? PLATFORM_ROLES.contains(role) : !role.retired())
                .map(role -> tenant ? Map.<String,Object>of("id",role.name(),"permissions",switch (role) {
                    case ADMIN -> PLATFORM_ADMIN_PERMISSIONS;
                    case AUDITOR -> List.of("AUDIT_READ");
                    default -> List.of();
                }) : new AccessControl.Principal(role.name(), role).view()).toList();
    }
    private static String legacyRecoveryAccount(State state) {
        if (state.revokedOrganizationIdentities.size() != 1 || state.requests.size() >= MAX_RECEIPTS)
            return null;
        // Legacy receipts establish ownership only when all possible writers of the sole
        // outstanding revocation point to the same account. Rebinding may move an identity
        // between accounts, so such a history needs an explicit recorded association.
        Set<String> candidates = new HashSet<>();
        for (Receipt receipt : state.requests.values()) {
            switch (receipt.action) {
                case "DELETE", "EXTERNAL_REVOKE" -> {
                    if (receipt.userId == null) return null;
                    candidates.add(receipt.userId);
                }
                case RECOVER_ORGANIZATION_LOGIN -> {
                    if (receipt.userId == null) return null;
                    candidates.remove(receipt.userId);
                }
                case "EXTERNAL_BIND" -> {
                    return null;
                }
            }
        }
        return candidates.size() == 1 ? candidates.iterator().next() : null;
    }

    private static String recoveryDigest(State state, User user, String issuer, String legacyAccount) {
        if (user == null || !user.deleted || user.organizationEnrolledAt == null) return null;
        var identity = user.revokedOrganizationIdentity;
        if (identity != null) {
            String digest = identity.bindingDigest();
            return (issuer == null || issuer.equals(identity.issuer())) && state.revokedOrganizationIdentities.contains(digest)
                    ? digest : null;
        }
        return user.id.equals(legacyAccount) ? state.revokedOrganizationIdentities.iterator().next() : null;
    }

    private static void revokeOrganizationIdentity(State state, User user) {
        var identity = user.externalIdentity;
        if (identity == null) return;
        blockOrganizationEnrollment(state, identity);
        for (User other : state.users.values()) {
            if (identity.equals(other.revokedOrganizationIdentity)) other.revokedOrganizationIdentity = null;
        }
        if (user.organizationEnrolledAt != null) user.revokedOrganizationIdentity = identity;
    }

    private static void blockOrganizationEnrollment(State state, ExternalIdentity identity) {
        if (identity == null) return;
        String digest = identity.bindingDigest();
        if (state.revokedOrganizationIdentities.contains(digest)) return;
        if (state.revokedOrganizationIdentities.size() >= MAX_REVOKED_ORGANIZATION_IDENTITIES)
            throw new TaskService.Conflict("ACCOUNT_EXTERNAL_REVOCATION_LIMIT");
        state.revokedOrganizationIdentities.add(digest);
    }

    static List<AccountGrants.Grant> grants(Map<String,AccountGrants.Role> roles, User user) {
        var grants = new ArrayList<>(user.grants);
        for (var role : roles.values()) {
            if (role.members().contains(user.id)) grants.addAll(role.grants());
        }
        return grants;
    }

    // Directory writes use global CAS. A selected tenant only depends on this account and its tenant.
    static String tenantRevision(State state, String tenant, String account, TenantDirectory.Login login) {
        var user = state.users.get(account);
        return hash(encode(Arrays.asList(tenant, state.tenants.get(tenant).version(), account, login,
                state.browserRevision(user), user.role, user.taskIds, user.nodeIds, grants(state.roles,user))));
    }

    static AccessControl.Principal principal(State state, User user) {
        return principal(state,user,user.role,state.roles);
    }

    static AccessControl.Principal migrationPrincipal(State state, User user) {
        return principal(state,user,user.role.effective(),state.unifiedRoles());
    }

    private static AccessControl.Principal principal(State state, User user, PlatformConfig.Role role,
                                                     Map<String,AccountGrants.Role> roles) {
        return new AccessControl.Principal(user.id, role, user.taskIds, state.revision, user.nodeIds,
                new AccountGrants.Effective(grants(roles,user)), displayName(state, user), state.browserRevision(user),
                auditDisplayName(state, user),state.tenants.containsKey(TenantOwnership.DEFAULT));
    }

    static AccessControl.Principal browserPrincipal(State state, String id, String revision) {
        var user = state.users.get(id);
        return user == null || !user.enabled || user.deleted || !Objects.equals(revision, state.browserRevision(user))
                ? null : principal(state, user);
    }

    static boolean browserRotationCurrent(State state, String id, String credentialRevision,
                                          AccessControl.Principal replacement) {
        return state != null && replacement.id.equals(id)
                && Objects.equals(state.revision, replacement.authorizationRevision)
                && Objects.equals(credentialRevision, replacement.browserSecurityRevision)
                && browserPrincipal(state, id, credentialRevision) != null;
    }

    static String displayName(State state, User user) {
        if (user.displayName != null) return user.displayName;
        return user.id.equals("legacy-admin") && !state.users.containsKey("admin") ? "admin" : user.id;
    }

    static String auditDisplayName(State state, User user) {
        String name = displayName(state, user);
        var identity = user.externalIdentity == null ? user.revokedOrganizationIdentity : user.externalIdentity;
        return identity != null && identity.subjectSha256().equals(hash(name)) ? user.id : name;
    }

    static void current(State state,AccessControl.Principal actor){
        if(actor!=null&&actor.authorizationRevision!=null&&!Objects.equals(actor.authorizationRevision,state.revision))throw new TaskService.Conflict("AUTHORIZATION_CHANGED");
    }
    static void validate(State state) {
        validate(state, false);
    }

    static void validateForMigration(State state) {
        validate(state, true);
    }

    private static void validate(State state, boolean offline) {
        if(state==null||(state.formatVersion != LEGACY_FORMAT && state.formatVersion != CANONICAL_FORMAT && state.formatVersion != TENANT_FORMAT)||!state.managed||state.identity==null||!state.identity.matches("[a-f0-9-]{36}")||state.revision==null||!state.revision.matches("[a-f0-9-]{36}")||state.version<1||state.users==null||state.users.size()>MAX_USERS||state.requests==null||state.requests.size()>MAX_RECEIPTS)throw new IllegalArgumentException("ACCOUNT_STATE_INVALID");
        if (state.browserSecurityRevision != null && !state.browserSecurityRevision.matches("[a-f0-9-]{36}"))
            throw new IllegalArgumentException("ACCOUNT_STATE_INVALID");
        if (state.revokedOrganizationIdentities == null
                || state.revokedOrganizationIdentities.size() > MAX_REVOKED_ORGANIZATION_IDENTITIES
                || state.revokedOrganizationIdentities.stream().anyMatch(digest -> digest == null || !digest.matches("[a-f0-9]{64}")))
            throw new IllegalArgumentException("ACCOUNT_STATE_INVALID");
        Set<String> hashes=new HashSet<>();Set<ExternalIdentity> bindings=new HashSet<>();boolean admin=false;
        for(Map.Entry<String,User> entry:state.users.entrySet()){
            User u=entry.getValue();if(u==null||!entry.getKey().equals(u.id)||!id(u.id)||u.role==null||u.tokenHash==null&&u.passwordVerifier==null&&u.organizationEnrolledAt==null
                    ||u.tokenHash!=null&&(!u.tokenHash.matches("[a-f0-9]{64}")||!hashes.add(u.tokenHash))
                    ||u.passwordVerifier!=null&&!PasswordCredential.valid(u.passwordVerifier)||u.deleted&&u.enabled)throw new IllegalArgumentException("ACCOUNT_STATE_INVALID");
            if (u.credentialRevision != null && !u.credentialRevision.matches("[a-f0-9-]{36}"))
                throw new IllegalArgumentException("ACCOUNT_STATE_INVALID");
            if(u.externalIdentity!=null&&(u.deleted||!bindings.add(u.externalIdentity)
                    ||state.revokedOrganizationIdentities.contains(u.externalIdentity.bindingDigest())))
                throw new IllegalArgumentException("ACCOUNT_STATE_INVALID");
            if (u.revokedOrganizationIdentity != null && (u.externalIdentity != null || u.organizationEnrolledAt == null))
                throw new IllegalArgumentException("ACCOUNT_STATE_INVALID");
            if (u.displayName != null && !AccountGrants.validName(u.displayName)) throw AccountGrants.invalid();
            AccountGrants.validated(u.grants);
            if (u.systemRoles == null || !u.systemRoles.isEmpty() && (state.formatVersion != TENANT_FORMAT
                    || !PLATFORM_ROLES.containsAll(u.systemRoles) || projection(u.systemRoles)!=u.role
                    || !u.systemRoles.equals(u.systemRoles.stream().distinct().sorted().toList()))) throw AccountGrants.invalid();
            scope(u.role,u.taskIds);nodeScope(u.role,u.nodeIds);if(u.enabled&&!u.deleted&&u.role==PlatformConfig.Role.ADMIN
                    &&(u.tokenHash!=null||u.passwordVerifier!=null))admin=true;
        }
        if (state.formatVersion == TENANT_FORMAT) {
            if (!state.tenants.containsKey(TenantOwnership.DEFAULT)) throw new IllegalArgumentException("TENANT_INVALID");
            for (var user : state.users.values())
                if (!PLATFORM_ROLES.contains(user.role) || user.grants.stream().anyMatch(g -> TenantDirectory.ASSIGNABLE.contains(g.permission())))
                    throw AccountGrants.invalid();
            for (var role : state.roles.values())
                if (role.grants().stream().anyMatch(g -> TenantDirectory.ASSIGNABLE.contains(g.permission())))
                    throw AccountGrants.invalid();
        }
        TenantDirectory.validate(state);
        if(!admin)throw new TaskService.Conflict("ACCOUNT_LAST_ADMIN");
        for(Map.Entry<String,Receipt> entry:state.requests.entrySet()){Receipt r=entry.getValue();if(!requestId(entry.getKey())||r==null||r.signature==null||!r.signature.matches("[a-f0-9]{64}")||!id(r.actorId)||r.userId!=null&&!id(r.userId)||!Arrays.asList("ACTIVATE","CREATE","UPDATE","TOKEN","PASSWORD","DELETE","EXTERNAL_BIND","EXTERNAL_REVOKE",RECOVER_ORGANIZATION_LOGIN,"REVOKE_SESSIONS","WORKSPACE_ROLE_SAVE","WORKSPACE_ROLE_DELETE","TASK_ROLE_SAVE","TASK_ROLE_DELETE","ROLE_SAVE","ROLE_DELETE","DIRECT_GRANTS_SAVE","MEMBERSHIPS_SAVE","SYSTEM_MEMBERS_SAVE","MIGRATE_ROLES",TenantDirectory.SAVE,TenantDirectory.SETTINGS).contains(r.action))throw new IllegalArgumentException("ACCOUNT_STATE_INVALID");}
        if (state.roles == null || state.roles.size() > AccountGrants.MAX_ROLES) throw AccountGrants.invalid();
        for (var entry : state.roles.entrySet()) {
            if (!id(entry.getKey()) || entry.getValue() == null) throw AccountGrants.invalid();
            for (var member : entry.getValue().members()) {
                var user = state.users.get(member);
                if (user == null || user.deleted) throw AccountGrants.invalid();
            }
        }
        if (state.workspaceRoles == null || state.taskRoles == null || state.importedRoles == null)
            throw new IllegalArgumentException("ACCOUNT_ROLE_MIGRATION_INVALID");
        if (state.requiresRoleDirectoryMigration()) {
            if (!offline || !state.tenants.isEmpty()) throw new IllegalArgumentException("ACCOUNT_ROLE_MIGRATION_INVALID");
            validateImportedRoles(state);
        }
    }

    private static void validateImportedRoles(State state) {
        if (state.formatVersion == LEGACY_FORMAT && !state.importedRoles.isEmpty()
                || state.formatVersion == CANONICAL_FORMAT && (!state.taskRoles.isEmpty() || !state.workspaceRoles.isEmpty())
                || state.importedRoles.size() > MAX_TASK_ROLES + MAX_WORKSPACE_ROLES)
            throw new IllegalArgumentException("ACCOUNT_ROLE_MIGRATION_INVALID");
        for (var entry : state.importedRoles.entrySet()) {
            if (entry.getValue() == null || !entry.getKey().equals(entry.getValue().key()))
                throw new IllegalArgumentException("ACCOUNT_ROLE_MIGRATION_INVALID");
        }
        var workspaceRoles = state.workspaceRoles();
        if (workspaceRoles.size() > MAX_WORKSPACE_ROLES) throw new IllegalArgumentException("WORKSPACE_ROLE_INVALID");
        for (var entry : workspaceRoles.entrySet()) {
            if (!id(entry.getKey()) || entry.getValue() == null) throw new IllegalArgumentException("WORKSPACE_ROLE_INVALID");
            for (String member : entry.getValue().members()) {
                User user = state.users.get(member);
                if (user == null || user.deleted || user.role != PlatformConfig.Role.WORKSPACE_READER)
                    throw new TaskService.Conflict("WORKSPACE_ROLE_MEMBER_REQUIRED");
            }
        }
        var taskRoles = state.taskRoles();
        if (taskRoles.size() > MAX_TASK_ROLES) throw new IllegalArgumentException("TASK_ROLE_INVALID");
        for (var entry : taskRoles.entrySet()) {
            if (!id(entry.getKey()) || entry.getValue() == null) throw new IllegalArgumentException("TASK_ROLE_INVALID");
            for (String member : entry.getValue().members()) {
                var user = state.users.get(member);
                if (user == null || user.deleted || user.role != PlatformConfig.Role.TASK_MEMBER)
                    throw new TaskService.Conflict("TASK_ROLE_MEMBER_REQUIRED");
            }
        }
    }
    static boolean id(String id){return id!=null&&id.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}");}
    private static boolean taskId(String id){return id!=null&&id.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}");}
    static boolean requestId(String id){return id!=null&&id.matches("[A-Za-z0-9_-]{8,128}");}
    private static void scope(PlatformConfig.Role role,List<String> ids){
        if(ids==null)return;if(role==PlatformConfig.Role.ADMIN||role==PlatformConfig.Role.TASK_MEMBER||!role.readsTasks()||ids.size()>10000)throw new IllegalArgumentException("ACCOUNT_SCOPE_INVALID");Set<String> unique=new HashSet<>();for(String id:ids)if(id==null||!id.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")||!unique.add(id))throw new IllegalArgumentException("ACCOUNT_SCOPE_INVALID");
    }
    private static void nodeScope(PlatformConfig.Role role,List<String> ids){
        if(ids==null)return;if(role==PlatformConfig.Role.ADMIN||role==PlatformConfig.Role.AUDITOR||ids.size()>10000)throw new IllegalArgumentException("ACCOUNT_NODE_SCOPE_INVALID");Set<String> unique=new HashSet<>();for(String id:ids)if(!id(id)||!unique.add(id))throw new IllegalArgumentException("ACCOUNT_NODE_SCOPE_INVALID");
    }
    private static User user(String id,JsonNode body,User previous){
        if(!id(id))throw new IllegalArgumentException("ACCOUNT_ID_INVALID");User u=new User();u.id=id;
        if (body.has("systemRoles")) assignSystem(u,body);
        else if (previous!=null && previous.role.name().equals(body.path("role").textValue())) {
            u.role=previous.role;
            u.systemRoles=previous.systemRoles;
        } else try{u.role=PlatformConfig.Role.valueOf(body.path("role").asText(""));}catch(Exception invalid){throw new IllegalArgumentException("ACCOUNT_ROLE_INVALID");}
        if(u.role.retired())throw new IllegalArgumentException("ACCOUNT_ROLE_INVALID");
        if(!body.path("enabled").isBoolean())throw new IllegalArgumentException("ACCOUNT_ENABLED_REQUIRED");u.enabled=body.path("enabled").asBoolean();
        JsonNode tasks=body.get("taskIds");if(tasks!=null&&!tasks.isNull()){if(!tasks.isArray())throw new IllegalArgumentException("ACCOUNT_SCOPE_INVALID");u.taskIds=new ArrayList<>();for(JsonNode task:tasks){if(!task.isTextual())throw new IllegalArgumentException("ACCOUNT_SCOPE_INVALID");u.taskIds.add(task.asText());}scope(u.role,u.taskIds);Collections.sort(u.taskIds);}
        JsonNode nodes=body.get("nodeIds");if(nodes==null){u.nodeIds=u.role==PlatformConfig.Role.ADMIN||u.role==PlatformConfig.Role.AUDITOR||previous==null||previous.nodeIds==null?null:new ArrayList<>(previous.nodeIds);}
        else if(!nodes.isNull()){if(!nodes.isArray())throw new IllegalArgumentException("ACCOUNT_NODE_SCOPE_INVALID");u.nodeIds=new ArrayList<>();for(JsonNode node:nodes){if(!node.isTextual())throw new IllegalArgumentException("ACCOUNT_NODE_SCOPE_INVALID");u.nodeIds.add(node.asText());}nodeScope(u.role,u.nodeIds);Collections.sort(u.nodeIds);}
        if(previous==null){if(!body.path("token").isTextual())throw new IllegalArgumentException("ACCOUNT_TOKEN_INVALID");u.tokenHash=tokenHash(body.path("token").asText(),true);}else{if(body.has("token"))throw new IllegalArgumentException("ACCOUNT_TOKEN_ROUTE_REQUIRED");u.tokenHash=previous.tokenHash;u.passwordVerifier=previous.passwordVerifier;u.externalIdentity=previous.externalIdentity;u.organizationEnrolledAt=previous.organizationEnrolledAt;}
        u.grants = previous == null ? List.of() : previous.grants;
        if (previous != null) u.credentialRevision = previous.credentialRevision;
        var name = body.get("displayName");
        if (name == null) u.displayName = previous == null ? null : previous.displayName;
        else if (!name.isNull()) {
            if (!name.isTextual() || !AccountGrants.validName(name.textValue().strip())) throw AccountGrants.invalid();
            u.displayName = name.textValue().strip();
        }
        if (previous != null && previous.organizationEnrolledAt != null) {
            u.revokedOrganizationIdentity = previous.revokedOrganizationIdentity;
            u.organizationNameOverride = previous.organizationNameOverride
                    || name != null && !Objects.equals(previous.displayName, u.displayName);
        }
        u.updatedAt=Instant.now().toString();return u;
    }
    private static final Set<AccountGrants.Permission> DELEGABLE_MEMBERSHIP_GRANTS = Set.of(
            AccountGrants.Permission.TASK_READ, AccountGrants.Permission.CONNECTION_READ,
            AccountGrants.Permission.NODE_READ, AccountGrants.Permission.WORKSPACE_READ,
            AccountGrants.Permission.CONNECTORS_READ, AccountGrants.Permission.GUIDE_READ);

    private static Map<String, AccountGrants.Role> assignableRoles(State state, AccessControl.Principal actor) {
        var scope = actor.grants.scope(AccountGrants.Permission.ACCOUNT_MEMBERSHIP_MANAGE);
        var roles = new LinkedHashMap<String, AccountGrants.Role>();
        state.roles.forEach((id, role) -> {
            if (scope.contains(id) && role.grants().stream().allMatch(grant -> DELEGABLE_MEMBERSHIP_GRANTS.contains(grant.permission())))
                roles.put(id, role);
        });
        return roles;
    }

    private static boolean canManageMember(State state, AccessControl.Principal actor, User user) {
        return user != null && user.enabled && !user.deleted && user.role.effective() == PlatformConfig.Role.MEMBER
                && !actor.id.equals(user.id) && !principal(state, user).grants.allows(AccountGrants.Permission.ACCOUNT_MEMBERSHIP_MANAGE);
    }

    static Map<String, Object> viewFor(State state, AccessControl.Principal actor) {
        current(state, actor);
        if (actor.administers()) return view(state);
        if (!actor.managesAccountMemberships()) throw new SecurityException("FORBIDDEN");
        var members = new LinkedHashMap<String, Map<String, Object>>();
        state.users.forEach((id, user) -> {
            if (canManageMember(state, actor, user)) members.put(id, Map.of("id", id,
                    "displayName", displayName(state, user), "role", user.role.name(), "enabled", true,
                    "organizationEnrolled", user.organizationEnrolledAt != null));
        });
        var roles = new LinkedHashMap<String, AccountGrants.Role>();
        assignableRoles(state, actor).forEach((id, role) -> roles.put(id, new AccountGrants.Role(role.name(),
                role.grants(), role.members().stream().filter(members::containsKey).toList())));
        return new LinkedHashMap<>(Map.of("mode", "MANAGED", "membershipsOnly", true, "revision", state.revision,
                "users", members.values(), "roles", roles));
    }

    static Map<String, Object> mutationView(State state, AccessControl.Principal actor, String action) {
        if (TenantDirectory.SETTINGS.equals(action)) return new LinkedHashMap<>(Map.of("revision",state.revision));
        if (actor.administers()) return view(state);
        var current = principal(state, state.users.get(actor.id));
        if (current.managesAccountMemberships()) return viewFor(state, current);
        if (current.revokesBrowserSessions()) return new LinkedHashMap<>(Map.of("revision", state.revision));
        throw new SecurityException("FORBIDDEN");
    }

    static Change mutate(State current,String action,String pathId,JsonNode body,String request,AccessControl.Principal actor,
                         java.util.function.UnaryOperator<String> keyedFingerprint)throws Exception{
        return mutate(current, action, pathId, body, request, actor, keyedFingerprint, false);
    }

    static Change mutate(State current, String action, String pathId, JsonNode body, String request,
                         AccessControl.Principal actor, java.util.function.UnaryOperator<String> keyedFingerprint,
                         boolean scopedCredentials) throws Exception {
        current(current,actor);
        boolean delegated = TenantDirectory.SETTINGS.equals(action);
        if (delegated && actor != null && body != null) {
            TenantDirectory.administrator(current,pathId,actor.id,TenantDirectory.Login.valueOf(body.path("authenticatedBy").asText()));
        }
        if (actor == null || !actor.administers() && !delegated && !(
                "MEMBERSHIPS_SAVE".equals(action) && actor.managesAccountMemberships()
                        && canManageMember(current, actor, current.users.get(pathId))
                || "REVOKE_SESSIONS".equals(action) && actor.revokesBrowserSessions()))
            throw new SecurityException("FORBIDDEN");
        if(!requestId(request)||body==null||!body.isObject())throw new IllegalArgumentException("ACCOUNT_REQUEST_INVALID");
        Set<String> allowed=new HashSet<>(Arrays.asList("expectedRevision"));if(action.equals("CREATE"))allowed.addAll(Arrays.asList("id","role","enabled","taskIds","nodeIds","token","displayName","roleIds"));if(action.equals("UPDATE"))allowed.addAll(Arrays.asList("role","enabled","taskIds","nodeIds","displayName"));if(delegated)allowed.add("authenticatedBy");if(action.equals(TenantDirectory.SAVE))allowed.addAll(List.of("quotas","selectedGrants"));if(delegated||action.equals(TenantDirectory.SAVE))allowed.addAll(List.of("name","members","loginMethods","status","customRoles","confirmed"));if(action.equals("ROLE_SAVE"))allowed.addAll(List.of("name","grants","members"));if(action.equals("DIRECT_GRANTS_SAVE"))allowed.add("grants");if(action.equals("MEMBERSHIPS_SAVE"))allowed.add("roleIds");if(action.equals("TOKEN"))allowed.add("token");if(action.equals("PASSWORD")&&keyedFingerprint!=null)allowed.add("password");if(action.equals("EXTERNAL_BIND"))allowed.addAll(List.of("issuer","subject"));if(action.equals(RECOVER_ORGANIZATION_LOGIN))allowed.addAll(List.of("issuer","confirmed"));
        if (current.formatVersion==TENANT_FORMAT && (delegated || action.equals(TenantDirectory.SAVE))) allowed.add("roleScopes");
        if (current.formatVersion==TENANT_FORMAT && delegated) allowed.add("selectedGrants");
        if (current.formatVersion==TENANT_FORMAT && actor.administers()) {
            if (Set.of("CREATE","UPDATE","MEMBERSHIPS_SAVE").contains(action)) allowed.addAll(List.of("systemRoles","roleIds"));
            if ("SYSTEM_MEMBERS_SAVE".equals(action)) allowed.add("members");
        }
        Iterator<String> names=body.fieldNames();while(names.hasNext())if(!allowed.contains(names.next()))throw new IllegalArgumentException("ACCOUNT_REQUEST_INVALID");
        String serialized=actor.id+":"+actor.role+":"+action+":"+pathId+":"+encode(body);
        String signature=keyedFingerprint==null?hash(serialized):keyedFingerprint.apply(serialized);
        Receipt old=current.requests.get(request);
        if(old!=null){if(!actor.id.equals(old.actorId)||!signature.equals(old.signature))throw new TaskService.Conflict("REQUEST_ID_REUSED");Change result=new Change();result.state=current;result.userId=old.userId;result.replayed=true;return result;}
        if(!body.path("expectedRevision").isTextual()||!Objects.equals(body.path("expectedRevision").asText(),current.revision))throw new TaskService.Conflict("ACCOUNTS_REVISION_CHANGED");
        if(!action.equals("ACTIVATE")&&!current.managed)throw new TaskService.Conflict("ACCOUNT_MANAGEMENT_NOT_ENABLED");
        State next=Model.JSON.readValue(Model.JSON.writeValueAsBytes(current),State.class);String subject=pathId;
        if(action.equals("ACTIVATE")){
            if(current.managed)throw new TaskService.Conflict("ACCOUNT_MANAGEMENT_ALREADY_ENABLED");next.managed=true;next.identity=UUID.randomUUID().toString();
        }else if(action.equals("REVOKE_SESSIONS")){
            if(pathId!=null)throw new IllegalArgumentException("ACCOUNT_REQUEST_INVALID");
            subject=null;
        }else if(action.equals(RECOVER_ORGANIZATION_LOGIN)){
            if (pathId == null || !body.path("confirmed").isBoolean() || !body.path("confirmed").booleanValue())
                throw new IllegalArgumentException("ACCOUNT_ORGANIZATION_RECOVERY_CONFIRMATION_REQUIRED");
            String issuer = body.path("issuer").textValue();
            if (!OidcBrowserLogin.validIssuer(issuer))
                throw new IllegalArgumentException("ACCOUNT_EXTERNAL_ISSUER_UNTRUSTED");
            User account = next.users.get(pathId);
            String digest = recoveryDigest(next, account, issuer, legacyRecoveryAccount(next));
            if (digest == null || !next.revokedOrganizationIdentities.remove(digest))
                throw new TaskService.Conflict("ACCOUNT_ORGANIZATION_LOGIN_NOT_REVOKED");
            if (account.displayName != null && digest.equals(new ExternalIdentity(issuer, hash(account.displayName)).bindingDigest()))
                account.displayName = null;
            account.revokedOrganizationIdentity = null;
        }else if(action.equals("CREATE")){
            subject = body.path("id").asText(null);
            if (next.users.containsKey(subject)) throw new TaskService.Conflict("ACCOUNT_EXISTS");
            if (next.users.size() >= MAX_USERS) throw new TaskService.Conflict("ACCOUNT_LIMIT");
            next.users.put(subject, user(subject, body, null));
            if (body.has("roleIds")) assignCustom(next,subject,next.roles.keySet(),body);
        } else if ("SYSTEM_MEMBERS_SAVE".equals(action)) {
            if (current.formatVersion!=TENANT_FORMAT || !actor.administers()) throw new SecurityException("FORBIDDEN");
            systemMembers(next,subject,body);
        } else if (delegated || action.equals(TenantDirectory.SAVE)) {
            TenantDirectory.save(next,subject,body,actor.id,delegated);
            var previous = current.tenants.get(pathId);
            var status = next.tenants.get(pathId).status();
            if (previous != null && previous.status() != status) {
                if (status == TenantDirectory.Status.ACTIVE && !body.path("confirmed").booleanValue())
                    throw new TaskService.Conflict("TENANT_REACTIVATION_CONFIRMATION_REQUIRED");
            }
        } else if (action.equals("ROLE_SAVE")) {
            if (!id(subject) || !body.path("name").isTextual()) throw AccountGrants.invalid();
            if (!next.roles.containsKey(subject) && next.roles.size() >= AccountGrants.MAX_ROLES)
                throw new TaskService.Conflict("ACCOUNT_ROLE_LIMIT");
            next.roles.put(subject, new AccountGrants.Role(body.path("name").textValue().strip(),
                    AccountGrants.parse(body.path("grants")), AccountGrants.strings(body.path("members"), MAX_USERS)));
        } else if (action.equals("ROLE_DELETE")) {
            if (next.roles.remove(subject) == null) throw new NoSuchElementException("ACCOUNT_ROLE_NOT_FOUND");
        }else{
            User previous=next.users.get(subject);if(previous==null)throw new NoSuchElementException("ACCOUNT_NOT_FOUND");if(previous.deleted)throw new TaskService.Conflict("ACCOUNT_DELETED");
            if(action.equals("UPDATE")){
                next.users.put(subject,user(subject,body,previous));
                if (body.has("roleIds")) assignCustom(next,subject,next.roles.keySet(),body);
            }
            else if (action.equals("DIRECT_GRANTS_SAVE")) {
                previous.grants = AccountGrants.parse(body.path("grants"));
                previous.updatedAt = Instant.now().toString();
            }
            else if (action.equals("MEMBERSHIPS_SAVE")) {
                Set<String> managed = actor.administers() ? current.roles.keySet() : assignableRoles(current, actor).keySet();
                if (body.has("systemRoles")) assignSystem(previous,body);
                assignCustom(next,subject,managed,body);
                previous.updatedAt = Instant.now().toString();
            }
            else if(action.equals("TOKEN")){if(!body.path("token").isTextual())throw new IllegalArgumentException("ACCOUNT_TOKEN_INVALID");previous.tokenHash=tokenHash(body.path("token").asText(),true);previous.updatedAt=Instant.now().toString();}
            else if(action.equals("PASSWORD")&&keyedFingerprint!=null){
                previous.passwordVerifier=PasswordCredential.create(body.path("password").textValue());
                previous.updatedAt=Instant.now().toString();
            }
            else if(action.equals("DELETE")){
                revokeOrganizationIdentity(next, previous);
                previous.enabled=false;previous.deleted=true;previous.externalIdentity=null;previous.updatedAt=Instant.now().toString();
                previous.grants = List.of();
                final String removed = subject;
                next.roles.replaceAll((id, role) -> role.without(removed));
            }else if(action.equals("EXTERNAL_BIND")){
                ExternalIdentity binding=ExternalIdentity.of(body.path("issuer").textValue(),body.path("subject").textValue());
                for(User other:next.users.values())if(other!=previous&&binding.equals(other.externalIdentity))
                    throw new TaskService.Conflict("ACCOUNT_EXTERNAL_IDENTITY_CONFLICT");
                if (!binding.equals(previous.externalIdentity)) blockOrganizationEnrollment(next, previous.externalIdentity);
                next.revokedOrganizationIdentities.remove(binding.bindingDigest());
                previous.revokedOrganizationIdentity=null;
                previous.externalIdentity=binding;previous.updatedAt=Instant.now().toString();
            }else if(action.equals("EXTERNAL_REVOKE")){
                revokeOrganizationIdentity(next, previous);
                previous.externalIdentity=null;previous.updatedAt=Instant.now().toString();
            }
            else throw new IllegalArgumentException("ACCOUNT_ACTION_INVALID");
        }
        if(subject!=null){User changed=next.users.get(subject);if(changed!=null&&changed.tokenHash!=null)for(User other:next.users.values())if(!other.id.equals(subject)&&Objects.equals(other.tokenHash,changed.tokenHash))throw new TaskService.Conflict("ACCOUNT_TOKEN_COLLISION");}
        if (current.formatVersion==TENANT_FORMAT && current.users.containsKey(actor.id)) {
            var self = current.users.get(actor.id);
            var updated = next.users.get(actor.id);
            var before = new AccountGrants.Effective(grants(current.roles,self));
            var after = new AccountGrants.Effective(grants(next.roles,updated));
            if (updated.assignedRoles().stream().anyMatch(role -> role != PlatformConfig.Role.MEMBER && !self.assignedRoles().contains(role))
                    || Arrays.stream(AccountGrants.Permission.values()).anyMatch(permission ->
                        !before.scope(permission).union(after.scope(permission)).equals(before.scope(permission))))
                throw new TaskService.Conflict("ACCOUNT_SELF_GRANT");
        }
        next.version = current.version + 1;
        next.revision = UUID.randomUUID().toString();
        boolean rotateAccount = scopedCredentials && changesAccountCredentials(current, action, subject, body);
        if (rotateAccount) next.users.get(subject).credentialRevision = next.revision;
        boolean keepGlobalRevision = rotateAccount || preservesBrowserSessions(current, action, subject, body)
                || scopedCredentials && Set.of("CREATE", RECOVER_ORGANIZATION_LOGIN).contains(action);
        next.browserSecurityRevision = keepGlobalRevision ? current.browserRevision() : null;
        Receipt receipt=new Receipt();receipt.actorId=actor.id;receipt.signature=signature;receipt.userId=subject;receipt.action=action;next.requests.put(request,receipt);while(next.requests.size()>MAX_RECEIPTS)next.requests.remove(next.requests.keySet().iterator().next());validate(next);
        AuditStore.Event event=event(next,action,subject,actor);event.clientRequestHash=hash(request);event.operationHash=signature;
        event.authorizationChange(AuditAuthorizationChange.between(current, next, action, subject));
        Change result=new Change();result.state=next;result.audit=event;result.userId=subject;return result;
    }
    static AuditStore.Event event(State state,String action,String subject,AccessControl.Principal actor){AuditStore.Event e=new AuditStore.Event();e.kind="ACCOUNT_COMMITTED";e.action="ACCOUNT_"+action;e.subjectId=subject;if(actor==null){e.actorId="bootstrap";e.actorRole="ADMIN";}else e.actor(actor);e.accessIdentity=state.identity;e.accessRevision=state.revision;e.accessVersion=state.version;e.status="COMMITTED";return e;}
    private static Map<String, AccountGrants.Role> activeRoleViews(State state) {
        var roles = new LinkedHashMap<>(state.roles);
        roles.replaceAll((id, role) -> new AccountGrants.Role(role.name(), AccountGrants.active(role.grants()), role.members()));
        return roles;
    }

    static Map<String,Object> view(State state){Map<String,Object> result=new LinkedHashMap<>();result.put("mode",state.managed?"MANAGED":"CONFIG");result.put("revision",state.revision);result.put("version",state.version);List<Map<String,Object>> users=new ArrayList<>();String legacyRecovery=legacyRecoveryAccount(state);for(User u:state.users.values()){Map<String,Object> row=new LinkedHashMap<>();row.put("id",u.id);row.put("displayName",displayName(state,u));row.put("grants",AccountGrants.active(u.grants));row.put("role",u.role.effective().name());if(state.formatVersion==TENANT_FORMAT)row.put("systemRoles",u.assignedRoles());row.put("enabled",u.enabled);row.put("deleted",u.deleted);row.put("taskIds",u.taskIds==null?null:new ArrayList<>(u.taskIds));row.put("nodeIds",u.nodeIds==null?null:new ArrayList<>(u.nodeIds));row.put("updatedAt",u.updatedAt);if(u.externalIdentity!=null)row.put("externalIdentity",u.externalIdentity);if(u.organizationEnrolledAt!=null){row.put("organizationEnrolled",true);row.put("organizationEnrolledAt",u.organizationEnrolledAt);}if(recoveryDigest(state,u,null,legacyRecovery)!=null)row.put("organizationLoginRecovery",true);users.add(row);}result.put("users",users);result.put("tenants",Map.copyOf(state.tenants));
        if (!state.tenants.isEmpty()) {
            var resources = new TreeMap<String,Map<TenantOwnership.Kind,Set<String>>>();
            for (var assignment : state.tenantOwners) {
                var resource = assignment.resource();
                if (resource.kind() == TenantOwnership.Kind.FILE) continue;
                resources.computeIfAbsent(assignment.tenant(), ignored -> new EnumMap<>(TenantOwnership.Kind.class))
                        .computeIfAbsent(resource.kind(), ignored -> new TreeSet<>()).add(resource.id());
            }
            result.put("tenantResources", resources);
            result.put("tenantsWithTasks", resources.keySet().stream()
                    .filter(id -> resources.get(id).containsKey(TenantOwnership.Kind.TASK)).toList());
        }
        boolean scoped = state.formatVersion == TENANT_FORMAT;
        result.put("tenantRoles",TenantDirectory.templates(state));
        if (scoped) result.put("tenantFilePermissions",TenantDirectory.FILE_ROLES.stream().sorted().toList());
        result.put("tenantPermissions",TenantDirectory.ASSIGNABLE);result.put("formatVersion",state.formatVersion);result.put("roles",activeRoleViews(state));result.put("defaultRoles",defaultRoles(scoped));return result;}

}
