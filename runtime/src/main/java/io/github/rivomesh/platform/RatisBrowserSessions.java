package io.github.rivomesh.platform;

import com.fasterxml.jackson.core.type.TypeReference;
import io.github.rivomesh.Model;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static io.github.rivomesh.platform.RatisControlStore.Change;
import static io.github.rivomesh.platform.RatisControlStore.Mutation;
import static io.github.rivomesh.platform.RatisControlStore.Status;
import static io.github.rivomesh.platform.RatisControlStore.Value;

/** Bounded browser sessions persisted by the same quorum as task commands. */
final class RatisBrowserSessions implements BrowserSessions.Store {
    private static final int SHARDS = 64;
    private static final int RETRIES = 8;
    private static final String COUNT = "security/sessions/count";
    private static final TypeReference<Map<String, Stored>> SESSIONS = new TypeReference<>() {};

    record Stored(RatisTaskCommands.Principal principal, String csrf, long lastSeen, long expiresAt, long idleMillis,
                  @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                  BrowserSessions.OidcSession provider) {
        boolean expired(long now, long expectedIdle) {
            return now >= expiresAt || now - lastSeen >= Math.min(idleMillis, expectedIdle);
        }

        Stored touched(long now) {
            return new Stored(principal, csrf, now, expiresAt, idleMillis, provider);
        }

        BrowserSessions.Session session(AccessControl.Principal actor) {
            return new BrowserSessions.Session(actor, csrf, lastSeen, expiresAt - lastSeen, idleMillis, expiresAt, provider);
        }
    }

    private final RatisControlStore store;
    private final ControlCipher cipher;
    private final TaskService tasks;
    private final Runnable confirmPolicy;
    private final int maximum;
    private final RatisOidcState oidc;

    RatisBrowserSessions(RatisControlStore store, TaskService tasks, PlatformConfig config, Runnable confirmPolicy,
                         RatisOidcState oidc) {
        this.store = store;
        this.tasks = tasks;
        this.confirmPolicy = confirmPolicy;
        cipher = new ControlCipher(config.cluster.ratis.commandKey, config.cluster.id, "ratis-browser-sessions");
        maximum = config.sessions.maximum;
        this.oidc = oidc;
    }

    @Override
    public BrowserSessions.Session insert(String digest, BrowserSessions.Session session) {
        if (session.oidcSession != null && oidc == null) throw new TaskService.Conflict("RATIS_OIDC_SESSION_UNAVAILABLE");
        confirmPolicy.run();
        String key = key(digest);
        var actor = tasks.currentPrincipal(session.principal);
        var proposed = new Stored(new RatisTaskCommands.Principal(actor.id, actor.role, actor.browserSecurityRevision),
                session.csrf, session.lastSeen,
                session.expiresAt, session.idleMillis, session.oidcSession);
        try {
            for (int attempt = 0; attempt < RETRIES; attempt++) {
                var count = store.value(COUNT);
                if (size(count) >= maximum) {
                    if (prune(session.lastSeen) == 0) throw new TaskService.Conflict("SESSION_CAPACITY_REACHED");
                    continue;
                }
                var shard = store.value(key);
                var entries = read(key, shard);
                if (entries.putIfAbsent(digest, proposed) != null) throw new TaskService.Conflict("SESSION_ID_REUSED");
                Change increment = new Change(COUNT, count.revision(), Integer.toString(size(count) + 1));
                Change saved = update(key, shard, entries);
                boolean committed = proposed.provider() == null ? commit(increment, saved)
                        : commit(increment, saved, oidc.admission(proposed.provider(), System.currentTimeMillis()));
                if (committed) return proposed.session(actor);
            }
            throw new ControlStore.Unavailable();
        } catch (IOException failure) {
            throw new ControlStore.Unavailable(failure);
        }
    }

    @Override
    public BrowserSessions.Session find(String digest, long now, long idleMillis) {
        confirmPolicy.run();
        try {
            String key = key(digest);
            var current = read(key, store.value(key)).get(digest);
            if (current == null || current.expired(now, idleMillis)
                    || current.provider() != null && (oidc == null || oidc.revoked(current.provider(), now))) return null;
            var actor = tasks.browserSessionPrincipal(current.principal().id(), current.principal().revision());
            return actor == null ? null : current.session(actor);
        } catch (IOException failure) {
            throw new ControlStore.Unavailable(failure);
        }
    }

    @Override
    public boolean rotate(String oldDigest, String newDigest, BrowserSessions.Session previous,
                          BrowserSessions.Session replacement, long now) {
        confirmPolicy.run();
        String oldKey = key(oldDigest);
        String newKey = key(newDigest);
        try {
            for (int attempt = 0; attempt < RETRIES; attempt++) {
                var oldValue = store.value(oldKey);
                var oldEntries = read(oldKey, oldValue);
                var current = oldEntries.get(oldDigest);
                if (current == null || current.expired(now, previous.idleMillis) || !current.csrf().equals(previous.csrf))
                    return false;
                var authority = tasks.guardBrowserRotation(current.principal().id(), current.principal().revision(),
                        replacement.principal);
                if (authority == null) return false;
                boolean sameShard = oldKey.equals(newKey);
                var newValue = sameShard ? oldValue : store.value(newKey);
                var newEntries = sameShard ? oldEntries : read(newKey, newValue);
                var rotated = new Stored(current.principal(), replacement.csrf, current.lastSeen(), current.expiresAt(),
                        current.idleMillis(), current.provider());
                if (newEntries.putIfAbsent(newDigest, rotated) != null) return false;
                oldEntries.remove(oldDigest);
                var changes = new java.util.ArrayList<Change>();
                changes.add(authority);
                changes.add(update(oldKey, oldValue, oldEntries));
                if (!sameShard) changes.add(update(newKey, newValue, newEntries));
                if (current.provider() != null) {
                    if (oidc == null) return false;
                    var provider = current.provider();
                    changes.add(oidc.admission(new BrowserSessions.OidcSession(provider.hash(),
                            Math.min(current.expiresAt(), now + 30_000), provider.sealedMaxKeyTicket()), now));
                }
                if (commit(changes.toArray(Change[]::new))) {
                    replacement.lastSeen = current.lastSeen();
                    return true;
                }
            }
            throw new ControlStore.Unavailable();
        } catch (IOException failure) {
            throw new ControlStore.Unavailable(failure);
        }
    }

    @Override
    public void touch(String digest, long now) {
        confirmPolicy.run();
        String key = key(digest);
        try {
            for (int attempt = 0; attempt < RETRIES; attempt++) {
                var value = store.value(key);
                var entries = read(key, value);
                var current = entries.get(digest);
                if (current == null || current.expired(now, current.idleMillis()) || now <= current.lastSeen()) return;
                entries.put(digest, current.touched(now));
                if (commit(update(key, value, entries))) return;
            }
            throw new ControlStore.Unavailable();
        } catch (IOException failure) {
            throw new ControlStore.Unavailable(failure);
        }
    }

    @Override
    public void remove(String digest) {
        confirmPolicy.run();
        String key = key(digest);
        try {
            for (int attempt = 0; attempt < RETRIES; attempt++) {
                var count = store.value(COUNT);
                var value = store.value(key);
                var entries = read(key, value);
                if (entries.remove(digest) == null) return;
                if (commit(new Change(COUNT, count.revision(), Integer.toString(size(count) - 1)),
                        update(key, value, entries))) return;
            }
            throw new ControlStore.Unavailable();
        } catch (IOException failure) {
            throw new ControlStore.Unavailable(failure);
        }
    }

    private int prune(long now) throws IOException {
        int reclaimed = 0;
        for (int index = 0; index < SHARDS; index++) {
            String key = shard(index);
            var count = store.value(COUNT);
            var value = store.value(key);
            if (value.revision() == 0) continue;
            var entries = read(key, value);
            int before = entries.size();
            entries.values().removeIf(entry -> entry.expired(now, entry.idleMillis()));
            int removed = before - entries.size();
            if (removed > 0 && commit(new Change(COUNT, count.revision(), Integer.toString(size(count) - removed)),
                    update(key, value, entries))) reclaimed += removed;
        }
        return reclaimed;
    }

    private Map<String, Stored> read(String key, Value value) throws IOException {
        if (value.revision() == 0 || value.value().isEmpty()) return new LinkedHashMap<>();
        return Model.JSON.readValue(cipher.open(key, value.value()), SESSIONS);
    }

    private Change update(String key, Value value, Map<String, Stored> entries) throws IOException {
        return new Change(key, value.revision(), entries.isEmpty() ? "" : cipher.seal(key, Model.JSON.writeValueAsString(entries)));
    }

    private boolean commit(Change... changes) throws IOException {
        return store.mutate(new Mutation(UUID.randomUUID(), List.of(changes))).status() == Status.APPLIED;
    }

    private static int size(Value value) {
        return value.revision() == 0 ? 0 : Integer.parseInt(value.value());
    }

    private static String key(String digest) {
        return shard(Integer.parseInt(digest.substring(0, 2), 16) % SHARDS);
    }

    private static String shard(int index) {
        return "security/sessions/shard/" + index;
    }

    @Override
    public void close() {
        // Sessions survive a single entry going offline.
    }
}
