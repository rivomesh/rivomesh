package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.Model;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static io.github.rivomesh.platform.RatisControlStore.Change;
import static io.github.rivomesh.platform.RatisControlStore.Mutation;
import static io.github.rivomesh.platform.RatisControlStore.Status;
import static io.github.rivomesh.platform.RatisControlStore.Value;

/** Cluster-owned account directory. A change and its audit entry become visible together. */
final class RatisManagedAccess {
    private static final String DIRECTORY = "security/account-directory";
    private static final String RECOVERY = "security/recovery-code-consumed";
    private static final String OIDC = "security/oidc/profile";
    private static final int RETRIES = 8;
    private static final int PASSWORD_TRIES = 5;
    private static final long WINDOW_MILLIS = 60_000;

    record Envelope(String signature, String sealed) {}
    record Provider(String revision, boolean enabled, PlatformConfig.Oidc settings, String requestId, String fingerprint) {
        boolean permitsEnrollment(AccountDirectory.ExternalIdentity identity, String verifiedRevision) {
            return enabled && settings != null && settings.enrollOnFirstSignIn && revision.equals(verifiedRevision)
                    && settings.issuer.equals(identity.issuer());
        }
    }
    private record Cached(long revision, AccountDirectory.State state) {}
    record Attempts(long window, int count) {}

    private final RatisControlStore store;
    private final RatisTaskCommands commands;
    private final ClusterConfig cluster;
    private final RatisCommandAudit audit;
    private final String bootstrapCodeSha256, recoveryCodeSha256;
    private volatile Cached cache;

    RatisManagedAccess(RatisControlStore store, RatisTaskCommands commands, ClusterConfig config) {
        this.store = store;
        this.commands = commands;
        this.cluster = config;
        audit = new RatisCommandAudit(store, config.id);
        bootstrapCodeSha256 = config.ratis.bootstrapCodeSha256;
        recoveryCodeSha256 = config.ratis.recoveryCodeSha256;
    }

    java.util.List<AuditStore.WorkspaceEntry> workspaceHistory(String scope,AuditStore local) throws AuditStore.Unavailable {
        try {
            commands.confirmPolicy();
            return audit.workspaceHistory(scope,local.workspaceEvents(scope));
        } catch (IOException invalid) {
            throw new AuditStore.Unavailable(invalid);
        }
    }

    RatisSqlCancellation sqlCancellation(String identity,String tenant,String connection,String execution) {
        return new RatisSqlCancellation(store,identity,tenant,connection,execution);
    }

    AccountDirectory.State accounts() {
        try {
            commands.confirmPolicy();
            return read(store.value(DIRECTORY));
        } catch (IOException error) {
            throw new ControlStore.Unavailable(error);
        }
    }

    Map<String,Object> scopedAudit(AuditProjection scope,String before,int limit,Map<String,String> filters)
            throws AuditStore.Unavailable {
        try {
            commands.confirmPolicy();
            var state = read(store.value(DIRECTORY));
            if (state == null || !new AuditProjection.Anchor(state.identity,state.version,state.revision).equals(scope.anchor()))
                throw new TaskService.Conflict("AUTHORIZATION_CHANGED");
            return audit.auditTimeline(before,limit,filters,scope);
        } catch (TaskService.Conflict | IllegalArgumentException rejected) {
            throw rejected;
        } catch (Exception failure) {
            throw new AuditStore.Unavailable(failure);
        }
    }

    TenantExecution execution(String task, String node, String operation, ClusterConfig config,
                              java.util.List<Change> guards) throws IOException {
        commands.confirmPolicy();
        var before = store.value(DIRECTORY);
        var binding = TenantExecution.require(read(before),task,node,operation,config.tenantNodes);
        if (binding != null && guards != null && guards.stream().noneMatch(g -> DIRECTORY.equals(g.key())))
            guards.add(new Change(DIRECTORY,before.revision(),before.value()));
        return binding;
    }

    Change guard(AccessControl.Principal actor) throws IOException {
        commands.confirmPolicy();
        var before = store.value(DIRECTORY);
        var state = read(before);
        if (state == null || actor.authorizationRevision == null) throw new SecurityException("FORBIDDEN");
        AccountDirectory.current(state, actor);
        var user = state.users.get(actor.id);
        if (user == null || !user.enabled || user.deleted) throw new SecurityException("FORBIDDEN");
        var scope = actor.tenantScope;
        if (scope == null) {
            if (user.role.effective() != actor.role) throw new SecurityException("FORBIDDEN");
        } else if (actor.administers() || TenantDirectory.membership(state,actor.id,scope.login(),scope.tenant()) == null
                || !scope.revision().equals(AccountDirectory.tenantRevision(state,scope.tenant(),actor.id,scope.login()))) {
            throw new SecurityException("FORBIDDEN");
        }
        // Include the existing encrypted directory in the resource CAS. An unrelated
        // resource write does not change the directory's logical authorization revision.
        return new Change(DIRECTORY, before.revision(), before.value());
    }

    // CT-04/06. A failed CAS publishes neither the resource nor its assignment.
    void bindResource(AccessControl.Principal actor, String tenant, TenantOwnership.Resource resource,
                      boolean published, java.util.List<Change> writes) throws IOException {
        // Audit head and guard-only writes can race without a policy change. Never rebase resource writes.
        for (int attempt = 0; attempt < 4; attempt++) {
            var authority = guard(actor);
            var before = store.value(DIRECTORY);
            if (before.revision() != authority.expectedRevision()) continue;
            var state = read(before);
            if (actor.tenantScope == null || !tenant.equals(actor.tenantScope.tenant()))
                throw new SecurityException("FORBIDDEN");
            var owners = new TenantOwnership(state.tenantOwners);
            if (published && owners.owns(tenant,resource.kind(),resource.id())) return;
            if (published || writes.isEmpty() || owners.assigned(resource.kind(),resource.id()))
                throw new SecurityException("FORBIDDEN");
            var next = Model.JSON.treeToValue(Model.JSON.valueToTree(state),AccountDirectory.State.class);
            var event = TaskService.assignTenantResource(next,actor,tenant,resource);
            if (commit(before,next,event,writes.toArray(Change[]::new))) return;
        }
        throw new TaskService.Conflict("AUTHORIZATION_CHANGED");
    }

    private Change directoryChange(long revision,AccountDirectory.State state) throws IOException {
        String contents = Model.JSON.writeValueAsString(state);
        String signature = commands.payloadSignature(contents);
        var envelope = new Envelope(signature,commands.stagePayload(DIRECTORY,signature,contents));
        return new Change(DIRECTORY,revision,Model.JSON.writeValueAsString(envelope));
    }

    // Stage ownership and its audit event in the same transaction as the node and resource claims.
    void stageTask(AccessControl.Principal actor,String task,List<Change> changes) throws IOException {
        var proof = guard(actor);
        var state = read(new Value(proof.expectedRevision(),proof.value()));
        var scope = actor.tenantScope;
        if (scope == null || !actor.grants.allows(AccountGrants.Permission.TASK_CREATE))
            throw new SecurityException("FORBIDDEN");
        TaskService.requireTenantTaskCount(state,scope.tenant(),task);
        var next = Model.JSON.treeToValue(Model.JSON.valueToTree(state),AccountDirectory.State.class);
        var event = TaskService.assignTenantResource(next,actor,scope.tenant(),
                new TenantOwnership.Resource(TenantOwnership.Kind.TASK,task));
        changes.add(directoryChange(proof.expectedRevision(),next));
        changes.addAll(audit.append(event));
    }

    Change guardBrowserRotation(String id, String credentialRevision, AccessControl.Principal replacement)
            throws IOException {
        var before = store.value(DIRECTORY);
        return AccountDirectory.browserRotationCurrent(read(before), id, credentialRevision, replacement)
                ? new Change(DIRECTORY, before.revision(), before.value()) : null;
    }

    void claim(String code, String administrator, String password) throws Exception {
        try {
            commands.confirmPolicy();
            var before = store.value(DIRECTORY);
            if (before.revision() != 0) throw new TaskService.Conflict("RATIS_SETUP_ALREADY_CLAIMED");
            if (!matchesCode(code, bootstrapCodeSha256)) {
                throw new SecurityException("RATIS_SETUP_CODE_INVALID");
            }
            var initial = AccountDirectory.initialPasswordAdmin(administrator, password);
            // Claim the platform and its first tenant in the same revision and audit transaction.
            if (cluster.ratis.bootstrapTenant) {
                initial.formatVersion = AccountDirectory.TENANT_FORMAT;
                initial.tenants.put(TenantOwnership.DEFAULT, new TenantDirectory.Tenant("Default",
                        TenantDirectory.Status.ACTIVE, java.util.EnumSet.allOf(TenantDirectory.Login.class),
                        Map.of(administrator, java.util.Set.of(TenantDirectory.Role.TENANT_ADMIN.name())),
                        Map.of(), Map.of(), 1));
                AccountDirectory.validate(initial);
            }
            var event = AccountDirectory.event(initial, "CLAIM", administrator, null);
            for (int attempt = 0; attempt < RETRIES; attempt++) {
                if (commit(before, initial, event)) return;
                before = store.value(DIRECTORY);
                if (before.revision() != 0) throw new TaskService.Conflict("RATIS_SETUP_ALREADY_CLAIMED");
            }
            throw new ControlStore.Unavailable();
        } catch (IOException error) {
            throw new ControlStore.Unavailable(error);
        }
    }

    void recover(String code, String id, String password) throws Exception {
        if (!matchesCode(code, recoveryCodeSha256)) throw new SecurityException("RATIS_RECOVERY_CODE_INVALID");
        try {
            commands.confirmPolicy();
            String verifier = null;
            for (int attempt = 0; attempt < RETRIES; attempt++) {
                var consumed = store.value(RECOVERY);
                if (consumed.revision() != 0) throw new TaskService.Conflict("RATIS_RECOVERY_CODE_CONSUMED");
                var before = store.value(DIRECTORY);
                var state = read(before);
                var user = state == null ? null : state.users.get(id);
                if (user == null || !user.enabled || user.deleted || user.role != PlatformConfig.Role.ADMIN) {
                    throw new TaskService.Conflict("RATIS_RECOVERY_ADMIN_REQUIRED");
                }
                if (verifier == null) verifier = PasswordCredential.create(password);
                var next = Model.JSON.readValue(Model.JSON.writeValueAsBytes(state), AccountDirectory.State.class);
                next.users.get(id).passwordVerifier = verifier;
                next.users.get(id).updatedAt = java.time.Instant.now().toString();
                next.version++;
                next.revision = UUID.randomUUID().toString();
                next.browserSecurityRevision = null;
                AccountDirectory.validate(next);
                var event = AccountDirectory.event(next, "RECOVER_PASSWORD", id, null);
                event.actorId = "offline-recovery";
                String attempts = passwordAttemptKey(id);
                if (commit(before, next, event, new Change(RECOVERY, 0, "used"),
                        new Change(attempts, store.value(attempts).revision(), ""))) return;
            }
            throw new ControlStore.Unavailable();
        } catch (IOException error) {
            throw new ControlStore.Unavailable(error);
        }
    }

    private static boolean matchesCode(String code, String digest) {
        return digest != null && code != null && code.matches("[A-Za-z0-9_-]{43}")
                && MessageDigest.isEqual(digest.getBytes(StandardCharsets.US_ASCII),
                        AccountDirectory.hash(code).getBytes(StandardCharsets.US_ASCII));
    }

    Map<String, Object> mutate(String action, String id, JsonNode body, String request,
                               AccessControl.Principal actor, boolean scopedCredentials) throws Exception {
        try {
            commands.confirmPolicy();
            for (int attempt = 0; attempt < RETRIES; attempt++) {
                var before = store.value(DIRECTORY);
                var state = read(before);
                if (state == null) throw new TaskService.Conflict("RATIS_SETUP_REQUIRED");
                var change = AccountDirectory.mutate(state, action, id, body, request, actor,
                        payload -> AccountDirectory.hash(commands.payloadSignature("account-change\n" + payload)),
                        scopedCredentials);
                String transition = TenantDirectory.SAVE.equals(action) ? TenantDrain.transition(state,change.state,id) : null;
                if (change.replayed || commit(before, change.state, change.audit,
                        transition == null ? Map.of() : drainChecks(state,id,!"SUSPENDED".equals(transition)))) {
                    var response = AccountDirectory.mutationView(change.state, actor, action);
                    response.put("authority", "SHARED");
                    response.put("subjectId", change.userId);
                    response.put("replayed", change.replayed);
                    return response;
                }
            }
            throw new ControlStore.Unavailable();
        } catch (IOException error) {
            throw new ControlStore.Unavailable(error);
        }
    }

    AccessControl.Principal enrollOrganization(AccountDirectory.ExternalIdentity identity, String verifiedName,
                                                 String verifiedRevision) {
        try {
            commands.confirmPolicy();
            for (int attempt = 0; attempt < RETRIES; attempt++) {
                // Profile publication also updates the directory. Read the directory first so its CAS
                // fences a profile change that races the callback.
                var before = store.value(DIRECTORY);
                var state = read(before);
                var profile = readProvider(store.value(OIDC));
                if (state == null) return null;
                var existing = AccountDirectory.externalPrincipal(state, identity);
                if (profile == null || !profile.permitsEnrollment(identity, verifiedRevision)) return existing;
                var enrollment = existing == null ? AccountDirectory.enrollOrganization(state, identity, verifiedName)
                        : AccountDirectory.refreshOrganizationName(state, identity, verifiedName);
                if (enrollment == null) return existing;
                if (commit(before, enrollment.state, enrollment.audit))
                    return AccountDirectory.externalPrincipal(enrollment.state, identity);
            }
            throw new ControlStore.Unavailable();
        } catch (IOException error) {
            throw new ControlStore.Unavailable(error);
        }
    }

    AccessControl.Principal authenticatePassword(String id, String password) {
        var state = accounts();
        if (state == null) return null;
        var user = id == null ? null : state.users.get(id);
        String verifier = user == null || !user.enabled || user.deleted ? null : user.passwordVerifier;
        String key = passwordAttemptKey(verifier == null ? null : id);
        try {
            long reservation = reserveAttempt(key);
            if (!PasswordCredential.matches(password, verifier)) return null;
            // A success resets its own window only if no subsequent attempt has been recorded.
            store.mutate(new Mutation(UUID.randomUUID(), key, reservation, ""));
            return AccountDirectory.principal(state,user);
        } catch (IOException error) {
            throw new ControlStore.Unavailable(error);
        }
    }

    private static String passwordAttemptKey(String id) {
        return "security/password-attempts/" + (id == null ? "unknown" : AccountDirectory.hash(id));
    }

    private long reserveAttempt(String key) throws IOException {
        for (int attempt = 0; attempt < RETRIES; attempt++) {
            var before = store.value(key);
            long now = System.currentTimeMillis();
            var current = before.revision() == 0 || before.value().isEmpty()
                    ? new Attempts(now, 0) : Model.JSON.readValue(before.value(), Attempts.class);
            if (now - current.window() >= WINDOW_MILLIS) current = new Attempts(now, 0);
            if (current.count() >= PASSWORD_TRIES) throw new TaskService.Conflict("ACCOUNT_PASSWORD_RATE_LIMITED");
            var next = new Attempts(current.window(), current.count() + 1);
            var result = store.mutate(new Mutation(UUID.randomUUID(), key, before.revision(), Model.JSON.writeValueAsString(next)));
            if (result.status() == Status.APPLIED) return result.revision();
        }
        throw new ControlStore.Unavailable();
    }

    private AccountDirectory.State read(Value value) throws IOException {
        if (value.revision() == 0) return null;
        var known = cache;
        if (known != null && known.revision() == value.revision()) return known.state();
        var envelope = Model.JSON.readValue(value.value(), Envelope.class);
        String contents = commands.readVerifiedPayload(DIRECTORY, envelope.signature(), envelope.sealed());
        var state = Model.JSON.readValue(contents, AccountDirectory.State.class);
        AccountDirectory.validate(state);
        cache = new Cached(value.revision(), state);
        return state;
    }

    Provider provider() {
        try {
            commands.confirmPolicy();
            return readProvider(store.value(OIDC));
        } catch (IOException failure) {
            throw new ControlStore.Unavailable(failure);
        }
    }

    Map<String, Object> configureProvider(JsonNode body, String requestId, AccessControl.Principal actor,
                                          PlatformConfig.Sessions sessions) throws Exception {
        if (!actor.administers()) throw new SecurityException("FORBIDDEN");
        if (requestId == null || !requestId.matches("[A-Za-z0-9_-]{8,128}")
                || !body.has("expectedRevision") || !body.path("enabled").isBoolean()) {
            throw new IllegalArgumentException("OIDC_CONFIG_INVALID");
        }
        if (!body.get("expectedRevision").isNull() && !body.path("expectedRevision").isTextual()) {
            throw new IllegalArgumentException("OIDC_CONFIG_INVALID");
        }
        String signature = commands.payloadSignature("oidc-profile\n" + actor.id + "\n" + Model.JSON.writeValueAsString(body));
        try {
            commands.confirmPolicy();
            for (int attempt = 0; attempt < RETRIES; attempt++) {
                var accountRoot = store.value(DIRECTORY);
                var directory = read(accountRoot);
                if (directory == null) throw new TaskService.Conflict("RATIS_SETUP_REQUIRED");
                AccountDirectory.current(directory, actor);
                var previous = store.value(OIDC);
                var active = readProvider(previous);
                if (active != null && requestId.equals(active.requestId())) {
                    if (!signature.equals(active.fingerprint())) throw new TaskService.Conflict("REQUEST_ID_REUSED");
                    return providerView(active);
                }
                if (!java.util.Objects.equals(active == null ? null : active.revision(), body.path("expectedRevision").textValue())) {
                    throw new TaskService.Conflict("OIDC_PROFILE_REVISION_CHANGED");
                }
                boolean enabled = body.get("enabled").booleanValue();
                PlatformConfig.Oidc settings = enabled ? providerSettings(body, active == null ? null : active.settings(), sessions, false)
                        : active == null ? null : active.settings();
                if (enabled) OidcBrowserLogin.validateSharedSettings(sessions, settings);
                if (!enabled && body.size() != 2) throw new IllegalArgumentException("OIDC_CONFIG_INVALID");
                var next = new Provider(UUID.randomUUID().toString(), enabled, settings, requestId, signature);
                var nextDirectory = Model.JSON.readValue(Model.JSON.writeValueAsBytes(directory), AccountDirectory.State.class);
                nextDirectory.version++;
                nextDirectory.revision = UUID.randomUUID().toString();
                nextDirectory.browserSecurityRevision = null;
                var event = AccountDirectory.event(nextDirectory, "OIDC_PROFILE", null, actor);
                event.clientRequestHash = AccountDirectory.hash(requestId);
                event.operationHash = AccountDirectory.hash(signature);
                String json = Model.JSON.writeValueAsString(next);
                String digest = commands.payloadSignature(json);
                var sealed = new Envelope(digest, commands.stagePayload(OIDC,digest,json));
                if (commit(accountRoot, nextDirectory, event,
                        new Change(OIDC,previous.revision(),Model.JSON.writeValueAsString(sealed)))) {
                    return providerView(next);
                }
            }
            throw new ControlStore.Unavailable();
        } catch (IOException failure) {
            throw new ControlStore.Unavailable(failure);
        }
    }

    static Map<String, Object> providerView(Provider profile) {
        var result = new java.util.LinkedHashMap<String, Object>();
        result.put("revision", profile == null ? null : profile.revision());
        result.put("enabled", profile != null && profile.enabled());
        result.put("status", profile != null && profile.enabled() ? "APPLIED" : "DISABLED");
        var settings = profile == null ? null : profile.settings();
        result.put("secretConfigured", settings != null && settings.clientSecret != null);
        result.put("protocol", settings == null ? PlatformConfig.Oidc.Protocol.OIDC : settings.method());
        if (settings != null) {
            result.put("issuer", settings.issuer);
            result.put("authorizationEndpoint", settings.authorizationEndpoint);
            result.put("tokenEndpoint", settings.tokenEndpoint);
            result.put("userInfoEndpoint", settings.userInfoEndpoint);
            result.put("clientId", settings.clientId);
            result.put("keyId", settings.keyId);
            result.put("rsaPublicKey", settings.rsaPublicKey);
            result.put("backChannelLogout", settings.backChannelLogout);
            result.put("enrollOnFirstSignIn", settings.enrollOnFirstSignIn);
            result.put("maxKeyAuthorizationEndpoint", settings.maxKeyAuthorizationEndpoint);
            result.put("maxKeyTicketEndpoint", settings.maxKeyTicketEndpoint);
            result.put("maxKeyTokenKeyConfigured", settings.maxKeyTokenKey != null);
        }
        return result;
    }

    private Provider readProvider(Value value) throws IOException {
        if (value.revision() == 0) return null;
        var envelope = Model.JSON.readValue(value.value(), Envelope.class);
        return Model.JSON.readValue(commands.readVerifiedPayload(OIDC,envelope.signature(),envelope.sealed()), Provider.class);
    }

    static PlatformConfig.Oidc providerSettings(JsonNode body, PlatformConfig.Oidc prior,
                                                PlatformConfig.Sessions sessions, boolean standalone) {
        var fields = java.util.Set.of("expectedRevision","enabled","issuer","authorizationEndpoint","tokenEndpoint",
                "clientId","keyId","rsaPublicKey","clientSecret","backChannelLogout","protocol","userInfoEndpoint",
                "maxKeyAuthorizationEndpoint","maxKeyTicketEndpoint","maxKeyTokenKey","enrollOnFirstSignIn");
        for (var names = body.fieldNames(); names.hasNext();) {
            if (!fields.contains(names.next())) throw new IllegalArgumentException("OIDC_CONFIG_INVALID");
        }
        if (!body.path("backChannelLogout").isBoolean()) throw new IllegalArgumentException("OIDC_CONFIG_INVALID");
        var settings = new PlatformConfig.Oidc();
        if (body.has("protocol")) {
            String protocol = body.path("protocol").textValue();
            if (protocol == null) throw new IllegalArgumentException("OIDC_CONFIG_INVALID");
            try {
                settings.protocol = PlatformConfig.Oidc.Protocol.valueOf(protocol);
            } catch (IllegalArgumentException invalid) {
                throw new IllegalArgumentException("OIDC_CONFIG_INVALID");
            }
        }
        var enrollment = body.path("enrollOnFirstSignIn");
        if (!enrollment.isMissingNode() && (!enrollment.isBoolean()
                || enrollment.booleanValue() && settings.method() == PlatformConfig.Oidc.Protocol.FORM_BASED))
            throw new IllegalArgumentException("OIDC_CONFIG_INVALID");
        settings.enrollOnFirstSignIn = enrollment.asBoolean();
        settings.maxKeyAuthorizationEndpoint = optionalText(body, "maxKeyAuthorizationEndpoint");
        settings.maxKeyTicketEndpoint = optionalText(body, "maxKeyTicketEndpoint");
        settings.maxKeyTokenKey = optionalText(body, "maxKeyTokenKey");
        settings.userInfoEndpoint = body.path("userInfoEndpoint").textValue();
        settings.issuer = body.path("issuer").textValue();
        settings.authorizationEndpoint = body.path("authorizationEndpoint").textValue();
        settings.tokenEndpoint = body.path("tokenEndpoint").textValue();
        settings.clientId = body.path("clientId").textValue();
        settings.keyId = body.path("keyId").textValue();
        settings.rsaPublicKey = body.path("rsaPublicKey").textValue();
        settings.backChannelLogout = body.path("backChannelLogout").booleanValue();
        settings.clientSecret = body.path("clientSecret").textValue();
        if (!body.has("clientSecret") && prior != null && prior.method() == settings.method()
                && java.util.Objects.equals(prior.issuer, settings.issuer)
                && java.util.Objects.equals(prior.clientId, settings.clientId)
                && java.util.Objects.equals(prior.tokenEndpoint, settings.tokenEndpoint)) {
            settings.clientSecret = prior.clientSecret;
        }
        if (!body.has("maxKeyTokenKey") && prior != null && settings.nativeMaxKeyToken()
                && java.util.Objects.equals(prior.issuer, settings.issuer)
                && java.util.Objects.equals(prior.authorizationEndpoint, settings.authorizationEndpoint)
                && java.util.Objects.equals(prior.maxKeyAuthorizationEndpoint, settings.maxKeyAuthorizationEndpoint)
                && java.util.Objects.equals(prior.clientId, settings.clientId)) {
            settings.maxKeyTokenKey = prior.maxKeyTokenKey;
        }
        OidcBrowserLogin.validateSettings(sessions, settings, standalone);
        return settings;
    }

    private static String optionalText(JsonNode body, String field) {
        var value = body.path(field);
        if (value.isMissingNode() || value.isNull()) return null;
        if (!value.isTextual() || value.textValue().isEmpty()) throw new IllegalArgumentException("OIDC_CONFIG_INVALID");
        return value.textValue();
    }

    private record Attestation(TenantDrain.Proof proof, long ownership, long configuration,
                               String directory) {}

    private static void requireDrain(boolean valid) {
        if (!valid) throw new TaskService.Conflict("TENANT_REMOTE_DRAIN_REQUIRED");
    }

    private static String drainKey(String tenant, String task) {
        return "tenant/drain/"+AuditStore.hash(tenant+"/"+task);
    }

    // A transition writes only the directory and audit. All observed evidence is compared in that same CAS.
    private final class Drain {
        final Map<String,Long> checks = new java.util.HashMap<>();
        private record Observation(String task, String node, String directory, String revision, String version,
                                   TenantDrain.Proof proof) {}
        final ArrayList<Observation> observations = new ArrayList<>();

        Value guard(String key) throws IOException {
            var value = store.value(key);
            checks.put(key,value.revision());
            requireDrain(checks.size() <= Mutation.MAX_CHECKS);
            return value;
        }

        Attestation inspect(AccountDirectory.State state, String tenant, String task, boolean stopped,
                            TenantDrain.Proof local) throws Exception {
            var ownership = guard(RatisNodeDirectory.ownerKey(task));
            requireDrain(ownership.revision() > 0 && !ownership.value().isEmpty());
            var owner = Model.JSON.readValue(ownership.value(),RatisNodeDirectory.TaskOwner.class);
            requireDrain(task.equals(owner.taskId()) && !Boolean.TRUE.equals(owner.deleted()) && owner.placement() == null
                    && (owner.transfer() == null || owner.transfer().complete()));
            String node = owner.nodeId();
            var allowed = cluster.tenantNodes.get(node);
            requireDrain(allowed != null && (allowed.contains("*") || allowed.contains(tenant)));
            for (String key : java.util.List.of(RatisTaskCommands.activeKey(task),RatisTaskCommands.cancellationKey(task))) {
                var pending = guard(key);
                requireDrain(pending.revision() == 0 || pending.value().isEmpty());
            }
            String key = RatisTaskCommands.configurationKey(task);
            var projection = guard(key);
            requireDrain(projection.revision() > 0 && !projection.value().isEmpty());
            var view = Model.JSON.readValue(projection.value(),RatisTaskCommands.ConfigurationView.class);
            requireDrain(node.equals(view.node()) && owner.directoryId().equals(view.directory()));
            var document = Model.JSON.readTree(commands.readVerifiedPayload(key,view.signature(),view.sealed()));
            String version = document.path("configurationVersion").asText("");
            requireDrain(task.equals(document.at("/config/pipelineId").textValue()) && !version.isBlank()
                    && view.revision().equals(document.path("revision").textValue()));
            var bindings = document.at("/config/connectionBindings");
            if (!bindings.isMissingNode() && !bindings.isNull()) {
                var assignments = new TenantOwnership(state.tenantOwners);
                requireDrain(bindings.isObject() && bindings.findValuesAsText("id").stream()
                        .allMatch(id -> assignments.owns(tenant,TenantOwnership.Kind.CONNECTION,id)));
            }
            Attestation prior = null;
            if (stopped && local == null) {
                String receipt = drainKey(tenant,task);
                var stored = guard(receipt);
                requireDrain(stored.revision() > 0 && !stored.value().isEmpty());
                var sealed = Model.JSON.readValue(stored.value(),Envelope.class);
                prior = Model.JSON.readValue(commands.readVerifiedPayload(receipt,sealed.signature(),sealed.sealed()),Attestation.class);
            }
            var proof = prior == null ? local : prior.proof();
            observations.add(new Observation(task,node,owner.directoryId(),view.revision(),version,proof));
            if (!stopped) return null;
            requireDrain(proof != null && tenant.equals(proof.tenant()) && proof.version() == state.tenants.get(tenant).version()
                    && task.equals(proof.task()) && node.equals(proof.node()) && view.revision().equals(proof.revision())
                    && proof.checkpoint().matches("[a-f0-9]{64}") && proof.fingerprint().matches("[a-f0-9]{64}"));
            var attestation = new Attestation(proof,ownership.revision(),projection.revision(),owner.directoryId());
            if (local == null) requireDrain(attestation.equals(prior));
            return attestation;
        }

        // Heartbeats update these keys frequently. Read each node once, after loading all task evidence.
        void checkNodes(boolean local) throws Exception {
            var members = new java.util.HashMap<String,RatisNodeDirectory.Registration>();
            for (var expected : observations) {
                String node = expected.node();
                var registration = members.get(node);
                if (registration == null) {
                    var registered = guard(RatisNodeDirectory.PREFIX+node);
                    requireDrain(registered.revision() > 0);
                    registration = Model.JSON.readValue(registered.value(),RatisNodeDirectory.Registration.class);
                    members.put(node,registration);
                }
                var worker = registration.node();
                requireDrain(registration.live(System.currentTimeMillis()) && node.equals(worker.id) && worker.executes()
                        && expected.directory().equals(worker.ownerDirectoryId));
                var task = registration.tasks().stream().filter(t -> expected.task().equals(t.id)).findFirst().orElse(null);
                requireDrain(task != null && expected.revision().equals(task.revision));
                var proof = expected.proof();
                if (proof == null) continue;
                requireDrain(registration.epoch() == proof.epoch() && worker.incarnation.equals(proof.incarnation())
                        && (("STOPPED".equals(task.desired) || "ARCHIVED".equals(task.desired))
                                && "STOPPED".equals(task.workerState)
                                || "PAUSED".equals(task.desired) && "PAUSED".equals(task.workerState)));
                if (local) commands.verifyStoppedOwner(proof,registration,expected.version(),task.desired);
            }
        }
    }

    private Map<String,Long> drainChecks(AccountDirectory.State state, String tenant, boolean stopped) {
        var drain = new Drain();
        var tasks = TenantDrain.tasks(state,tenant);
        // Reserve room for all six checks per task before suspension, including its eventual proof.
        if (tasks.size() > Mutation.MAX_CHECKS / 6) throw new TaskService.Conflict("TENANT_DRAIN_LIMIT");
        try {
            for (String task : tasks) drain.inspect(state,tenant,task,stopped,null);
            drain.checkNodes(false);
            return drain.checks;
        } catch (Exception invalid) {
            throw new TaskService.Conflict("TENANT_REMOTE_DRAIN_REQUIRED");
        }
    }

    boolean drained(AccountDirectory.State state, String tenant) {
        try {
            var current = accounts();
            if (current == null || !current.revision.equals(state.revision)
                    || current.tenants.get(tenant).status() != TenantDirectory.Status.SUSPENDED) return false;
            drainChecks(current,tenant,true);
            return true;
        } catch (RuntimeException unavailable) {
            return false;
        }
    }

    void acknowledgeStop(TenantDrain.Proof proof) {
        try {
            commands.confirmPolicy();
            for (int attempt = 0; attempt < RETRIES; attempt++) {
                var drain = new Drain();
                var state = read(drain.guard(DIRECTORY));
                requireDrain(state != null && proof.tenant().equals(TenantExecution.owner(state,proof.task()))
                        && state.tenants.get(proof.tenant()).status() == TenantDirectory.Status.SUSPENDED);
                var receipt = drain.inspect(state,proof.tenant(),proof.task(),true,proof);
                drain.checkNodes(true);
                String key = drainKey(proof.tenant(),proof.task());
                var prior = store.value(key);
                String content = Model.JSON.writeValueAsString(receipt);
                String signature = commands.payloadSignature(content);
                if (prior.revision() > 0) {
                    var envelope = Model.JSON.readValue(prior.value(),Envelope.class);
                    if (content.equals(commands.readVerifiedPayload(key,envelope.signature(),envelope.sealed()))) return;
                }
                var signed = new Envelope(signature,commands.stagePayload(key,signature,content));
                var changes = new ArrayList<Change>();
                changes.add(new Change(key,prior.revision(),Model.JSON.writeValueAsString(signed)));
                var scope = new TenantExecution(proof.tenant(),proof.version(),state.revision,proof.task(),proof.node(),proof.revision(),null);
                TenantTaskSlots.ratis(store,changes,scope,"STOP",null,"SUCCEEDED");
                if (store.mutate(new Mutation(UUID.randomUUID(),changes,null,drain.checks)).status() == Status.APPLIED) return;
            }
        } catch (Exception invalid) {
            throw new TaskService.Conflict("TENANT_REMOTE_DRAIN_REQUIRED");
        }
        throw new ControlStore.Unavailable();
    }

    private boolean commit(Value before, AccountDirectory.State state, AuditStore.Event event, Change... related) throws IOException {
        return commit(before,state,event,Map.of(),related);
    }

    private boolean commit(Value before, AccountDirectory.State state, AuditStore.Event event,
                           Map<String,Long> checks, Change... related) throws IOException {
        var changes = new ArrayList<Change>();
        changes.add(directoryChange(before.revision(),state));
        changes.addAll(java.util.List.of(related));
        changes.addAll(audit.append(event));
        var result = store.mutate(new Mutation(UUID.randomUUID(), changes,null,checks));
        if (result.status() != Status.APPLIED) return false;
        cache = new Cached(result.revision(), state);
        return true;
    }
}
