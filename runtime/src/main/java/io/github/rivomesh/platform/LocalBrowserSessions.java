package io.github.rivomesh.platform;

import io.github.rivomesh.Model;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Objects;
import java.util.UUID;

/** Remembered browser sessions in a standalone controller's private state directory. */
final class LocalBrowserSessions implements BrowserSessions.Store {
    private static final int RECORD_BYTES = 8192;

    record Stored(String epoch, String actorId, PlatformConfig.Role role, String authorizationRevision,
                  String csrf, long lastSeen, long expiresAt, long idleMillis,
                  BrowserSessions.OidcSession provider) {
        boolean expired(String currentEpoch, long now, long idleLimit) {
            return !currentEpoch.equals(epoch) || now >= expiresAt
                    || now - lastSeen >= Math.min(idleMillis, idleLimit);
        }

        Stored touched(long now) {
            return new Stored(epoch, actorId, role, authorizationRevision, csrf, now, expiresAt, idleMillis, provider);
        }
    }

    private final Path directory;
    private final TaskService tasks;
    private final String epoch;
    private final int maximum;
    private final BrowserSessions.MemoryStore ephemeral;

    static BrowserSessions.Store open(Path state, PlatformConfig.Sessions policy, TaskService tasks) throws IOException {
        Path path = state.resolve("browser-sessions");
        if (policy.enabled) return new LocalBrowserSessions(path, policy, tasks);
        if (Files.exists(path, LinkOption.NOFOLLOW_LINKS)) {
            PrivateFiles.directory(path);
            PrivateFiles.write(path.resolve("policy"), new byte[0]);
        }
        return new BrowserSessions.MemoryStore(policy.maximum);
    }

    private LocalBrowserSessions(Path directory, PlatformConfig.Sessions policy, TaskService tasks) throws IOException {
        this.directory = directory;
        this.tasks = tasks;
        maximum = policy.maximum;
        ephemeral = new BrowserSessions.MemoryStore(maximum);
        PrivateFiles.directory(directory);
        try { Files.setPosixFilePermissions(directory, PosixFilePermissions.fromString("rwx------")); }
        catch (UnsupportedOperationException ignored) { /* The deployment manages ACLs. */ }
        String fingerprint = AccountDirectory.hash(policy.secureCookie + "|" + policy.publicOrigin + "|"
                + policy.idleSeconds + "|" + policy.absoluteSeconds);
        Path policyFile = directory.resolve("policy");
        String existing;
        try { existing = new String(PrivateFiles.read(policyFile, 128), StandardCharsets.US_ASCII); }
        catch (NoSuchFileException absent) { existing = ""; }
        if (existing.matches(fingerprint + ":[0-9a-f-]{36}")) {
            epoch = existing;
        } else {
            epoch = fingerprint + ":" + UUID.randomUUID();
            PrivateFiles.write(policyFile, epoch.getBytes(StandardCharsets.US_ASCII));
        }
    }

    @Override
    public BrowserSessions.Session insert(String digest, BrowserSessions.Session session) {
        return insert(digest, session, false);
    }

    @Override
    public synchronized BrowserSessions.Session insert(String digest, BrowserSessions.Session session,
                                                       boolean rememberBrowser) {
        Path key = path(digest);
        try {
            int active = ephemeral.activeCount(session.lastSeen);
            try (var files = Files.newDirectoryStream(directory, "*.json")) {
                for (Path file : files) {
                    Stored candidate = read(file);
                    if (candidate == null) continue;
                    if (candidate.expired(epoch, session.lastSeen, session.idleMillis)
                            || tasks.browserSessionPrincipal(candidate.actorId, candidate.authorizationRevision) == null)
                        Files.deleteIfExists(file);
                    else active++;
                }
            }
            if (active >= maximum) throw new TaskService.Conflict("SESSION_CAPACITY_REACHED");
            if (Files.exists(key, LinkOption.NOFOLLOW_LINKS)) throw new TaskService.Conflict("SESSION_ID_REUSED");
            if (!rememberBrowser) return ephemeral.insert(digest, session);
            var actor = session.principal;
            write(key, new Stored(epoch, actor.id, actor.role, actor.browserSecurityRevision, session.csrf,
                    session.lastSeen, session.expiresAt, session.idleMillis, session.oidcSession));
            return session;
        } catch (IOException failure) {
            throw new ControlStore.Unavailable(failure);
        }
    }

    @Override
    public synchronized BrowserSessions.Session find(String digest, long now, long idleMillis) {
        BrowserSessions.Session memory = ephemeral.find(digest, now, idleMillis);
        if (memory != null) return memory;
        try {
            Stored stored = read(path(digest));
            if (stored == null || stored.expired(epoch, now, idleMillis)) return null;
            var actor = tasks.browserSessionPrincipal(stored.actorId, stored.authorizationRevision);
            if (actor == null) return null;
            return new BrowserSessions.Session(actor, stored.csrf, stored.lastSeen, stored.expiresAt - stored.lastSeen,
                    stored.idleMillis, stored.expiresAt, stored.provider);
        } catch (IOException failure) {
            throw new ControlStore.Unavailable(failure);
        }
    }

    @Override
    public synchronized boolean rotate(String oldDigest, String newDigest, BrowserSessions.Session previous,
                                       BrowserSessions.Session replacement, long now) {
        var memory = ephemeral.find(oldDigest, now, Long.MAX_VALUE);
        if (memory != null) {
            synchronized (tasks) {
                return tasks.browserRotationCurrent(memory.principal.id, memory.principal.browserSecurityRevision, replacement.principal)
                        && ephemeral.rotate(oldDigest, newDigest, previous, replacement, now);
            }
        }
        Path oldPath = path(oldDigest);
        Path newPath = path(newDigest);
        try {
            var stored = read(oldPath);
            if (stored == null || stored.expired(epoch, now, previous.idleMillis) || !stored.csrf.equals(previous.csrf)
                    || Files.exists(newPath, LinkOption.NOFOLLOW_LINKS)) return false;
            synchronized (tasks) {
                if (!tasks.browserRotationCurrent(stored.actorId, stored.authorizationRevision, replacement.principal))
                    return false;
                replacement.lastSeen = Math.max(replacement.lastSeen, stored.lastSeen);
                // Updating before renaming leaves one recoverable session if the rename is interrupted.
                write(oldPath, new Stored(epoch, stored.actorId, stored.role, stored.authorizationRevision, replacement.csrf,
                        replacement.lastSeen, stored.expiresAt, stored.idleMillis, stored.provider));
                PrivateFiles.moveWithinDirectory(oldPath, newPath);
                return true;
            }
        } catch (IOException failure) {
            throw new ControlStore.Unavailable(failure);
        }
    }

    @Override
    public synchronized void touch(String digest, long now) {
        if (ephemeral.find(digest, now, Long.MAX_VALUE) != null) {
            ephemeral.touch(digest, now);
            return;
        }
        try {
            Path path = path(digest);
            Stored stored = read(path);
            if (stored != null && !stored.expired(epoch, now, stored.idleMillis) && now > stored.lastSeen)
                write(path, stored.touched(now));
        } catch (IOException failure) {
            throw new ControlStore.Unavailable(failure);
        }
    }

    @Override
    public synchronized void remove(String digest) {
        ephemeral.remove(digest);
        try { PrivateFiles.delete(path(digest)); }
        catch (IOException failure) { throw new ControlStore.Unavailable(failure); }
    }

    private Path path(String digest) {
        if (!Objects.requireNonNull(digest).matches("[0-9a-f]{64}")) throw new IllegalArgumentException("SESSION_ID_INVALID");
        return directory.resolve(digest + ".json");
    }

    private static Stored read(Path path) throws IOException {
        if (Files.isSymbolicLink(path)) throw new IOException("SESSION_STORAGE_INVALID");
        try { return Model.JSON.readValue(PrivateFiles.read(path, RECORD_BYTES), Stored.class); }
        catch (NoSuchFileException absent) { return null; }
    }

    private static void write(Path path, Stored stored) throws IOException {
        PrivateFiles.write(path, Model.JSON.writeValueAsBytes(stored));
    }

    @Override
    public void close() {
        ephemeral.close();
    }
}
