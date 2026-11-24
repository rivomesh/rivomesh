package io.github.rivomesh.platform;

import com.fasterxml.jackson.core.type.TypeReference;
import io.github.rivomesh.Model;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import static io.github.rivomesh.platform.RatisControlStore.Change;
import static io.github.rivomesh.platform.RatisControlStore.Mutation;
import static io.github.rivomesh.platform.RatisControlStore.Status;
import static io.github.rivomesh.platform.RatisControlStore.Value;

final class RatisOidcState implements OidcBrowserLogin.AttemptStore {
    private static final String ATTEMPTS = "security/oidc/attempts";
    private static final int RETRIES = 8, MAX_ATTEMPTS = 256, MAX_REVOCATIONS_PER_SHARD = 2048;
    private static final long REVOCATION_MILLIS = 7 * 24 * 60 * 60 * 1000L + 600_000L;
    private static final TypeReference<Map<String, Long>> EXPIRIES = new TypeReference<>() {};

    private final RatisControlStore store;
    private final Runnable confirm;

    RatisOidcState(RatisControlStore store, Runnable confirm) {
        this.store = store;
        this.confirm = confirm;
    }

    @Override
    public void beginOidc(String stateHash, long lifetimeMillis) {
        confirm.run();
        try {
            for (int i = 0; i < RETRIES; i++) {
                long now = System.currentTimeMillis();
                var value = store.value(ATTEMPTS);
                var attempts = current(value, now);
                if (attempts.size() >= MAX_ATTEMPTS) throw new TaskService.Conflict("OIDC_LOGIN_CAPACITY_REACHED");
                if (attempts.putIfAbsent(stateHash, now + lifetimeMillis) != null) throw new OidcBrowserLogin.Denied();
                if (commit(ATTEMPTS, value, attempts)) return;
            }
            throw new ControlStore.Unavailable();
        } catch (IOException failure) {
            throw new ControlStore.Unavailable(failure);
        }
    }

    @Override
    public boolean consumeOidc(String stateHash) {
        confirm.run();
        try {
            for (int i = 0; i < RETRIES; i++) {
                var value = store.value(ATTEMPTS);
                var attempts = current(value, System.currentTimeMillis());
                if (attempts.remove(stateHash) == null) return false;
                if (commit(ATTEMPTS, value, attempts)) return true;
            }
            throw new ControlStore.Unavailable();
        } catch (IOException failure) {
            throw new ControlStore.Unavailable(failure);
        }
    }

    void revoke(OidcBrowserLogin.Logout logout) {
        confirm.run();
        String key = revocationKey(logout.providerSessionHash());
        try {
            for (int i = 0; i < RETRIES; i++) {
                long now = System.currentTimeMillis();
                if (logout.expiresAt() <= now) throw new OidcBrowserLogin.Denied();
                var value = store.value(key);
                var revoked = current(value, now);
                if (revoked.containsKey(logout.providerSessionHash())) return;
                if (revoked.size() >= MAX_REVOCATIONS_PER_SHARD) throw new TaskService.Conflict("OIDC_LOGOUT_CAPACITY_REACHED");
                revoked.put(logout.providerSessionHash(), now + REVOCATION_MILLIS);
                if (commit(key, value, revoked)) return;
            }
            throw new ControlStore.Unavailable();
        } catch (IOException failure) {
            throw new ControlStore.Unavailable(failure);
        }
    }

    Change admission(BrowserSessions.OidcSession session, long now) throws IOException {
        String key = revocationKey(session.hash());
        var value = store.value(key);
        if (session.admissionExpiresAt() <= now || current(value, now).containsKey(session.hash())) {
            throw new TaskService.Conflict("OIDC_PROVIDER_SESSION_REVOKED");
        }
        return new Change(key, value.revision(), value.revision() == 0 ? "{}" : value.value());
    }

    boolean revoked(BrowserSessions.OidcSession session, long now) throws IOException {
        return current(store.value(revocationKey(session.hash())), now).containsKey(session.hash());
    }

    private static Map<String, Long> current(Value value, long now) throws IOException {
        if (value.revision() == 0) return new LinkedHashMap<>();
        var entries = Model.JSON.readValue(value.value(), EXPIRIES);
        entries.values().removeIf(expiry -> expiry <= now);
        return entries;
    }

    private boolean commit(String key, Value value, Map<String, Long> entries) throws IOException {
        return store.mutate(new Mutation(UUID.randomUUID(), key, value.revision(), Model.JSON.writeValueAsString(entries)))
                .status() == Status.APPLIED;
    }

    private static String revocationKey(String sessionHash) {
        return "security/oidc/logout/" + sessionHash.substring(0, 2);
    }
}
