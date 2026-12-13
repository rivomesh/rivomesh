package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.Model;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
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
    private final RatisCommandAudit audit;
    private final String bootstrapCodeSha256, recoveryCodeSha256;
    private volatile Cached cache;

    RatisManagedAccess(RatisControlStore store, RatisTaskCommands commands, ClusterConfig config) {
        this.store = store;
        this.commands = commands;
        audit = new RatisCommandAudit(store, config.id);
        bootstrapCodeSha256 = config.ratis.bootstrapCodeSha256;
        recoveryCodeSha256 = config.ratis.recoveryCodeSha256;
    }

    AccountDirectory.State accounts() {
        try {
            commands.confirmPolicy();
            return read(store.value(DIRECTORY));
        } catch (IOException error) {
            throw new ControlStore.Unavailable(error);
        }
    }

    Change guard(AccessControl.Principal actor) throws IOException {
        commands.confirmPolicy();
        var before = store.value(DIRECTORY);
        var state = read(before);
        if (state == null || actor.authorizationRevision == null) throw new SecurityException("FORBIDDEN");
        AccountDirectory.current(state, actor);
        var user = state.users.get(actor.id);
        if (user == null || !user.enabled || user.deleted || user.role.effective() != actor.role)
            throw new SecurityException("FORBIDDEN");
        // Include the existing encrypted directory in the resource CAS. An unrelated
        // resource write does not change the directory's logical authorization revision.
        return new Change(DIRECTORY, before.revision(), before.value());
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
                               AccessControl.Principal actor, Change... guards) throws Exception {
        return mutate(action, id, body, request, actor, false, guards);
    }

    Map<String, Object> mutate(String action, String id, JsonNode body, String request,
                               AccessControl.Principal actor, boolean scopedCredentials, Change... guards) throws Exception {
        try {
            commands.confirmPolicy();
            for (int attempt = 0; attempt < RETRIES; attempt++) {
                var before = store.value(DIRECTORY);
                var state = read(before);
                if (state == null) throw new TaskService.Conflict("RATIS_SETUP_REQUIRED");
                var change = AccountDirectory.mutate(state, action, id, body, request, actor,
                        payload -> AccountDirectory.hash(commands.payloadSignature("account-change\n" + payload)),
                        false, scopedCredentials);
                if (change.replayed || commit(before, change.state, change.audit, guards)) {
                    var response = AccountDirectory.mutationView(change.state, actor);
                    response.put("authority", "SHARED");
                    response.put("subjectId", change.userId);
                    response.put("replayed", change.replayed);
                    return response;
                }
                for (var guard : guards) {
                    if (store.value(guard.key()).revision() != guard.expectedRevision())
                        throw new TaskService.Conflict("ACCOUNT_MIGRATION_VOTER_CONFIGURATION_CHANGED");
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

    private boolean commit(Value before, AccountDirectory.State state, AuditStore.Event event, Change... related) throws IOException {
        String contents = Model.JSON.writeValueAsString(state);
        String signature = commands.payloadSignature(contents);
        var envelope = new Envelope(signature, commands.stagePayload(DIRECTORY, signature, contents));
        var changes = new ArrayList<Change>();
        changes.add(new Change(DIRECTORY, before.revision(), Model.JSON.writeValueAsString(envelope)));
        changes.addAll(java.util.List.of(related));
        changes.addAll(audit.append(event));
        var result = store.mutate(new Mutation(UUID.randomUUID(), changes));
        if (result.status() != Status.APPLIED) return false;
        cache = new Cached(result.revision(), state);
        return true;
    }
}
