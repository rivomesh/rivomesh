package io.github.rivomesh.platform;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Clock;
import java.util.*;

/** Opaque browser credentials. No API token or raw session ID is retained in the store. */
final class BrowserSessions implements AutoCloseable {
    interface Store extends AutoCloseable {
        Session insert(String digest, Session session);
        default Session insert(String digest, Session session, boolean rememberBrowser) {
            return insert(digest, session);
        }
        Session find(String digest, long now, long idleMillis);
        void remove(String digest);
        void touch(String digest, long now);
        void close();
    }
    static final class MemoryStore implements Store {
        private final Map<String,Session> sessions = new HashMap<>();
        private final int maximum;
        MemoryStore(int maximum) { this.maximum = maximum; }
        public synchronized Session insert(String digest, Session session) {
            activeCount(session.lastSeen);
            if (sessions.size() >= maximum) throw new TaskService.Conflict("SESSION_CAPACITY_REACHED");
            sessions.put(digest, session); return session;
        }
        synchronized int activeCount(long now) {
            sessions.values().removeIf(session -> now >= session.expiresAt || now - session.lastSeen >= session.idleMillis);
            return sessions.size();
        }
        public synchronized Session find(String digest, long now, long idleMillis) {
            Session session = sessions.get(digest);
            if (session != null && (now >= session.expiresAt || now - session.lastSeen >= Math.min(session.idleMillis, idleMillis))) { sessions.remove(digest); return null; }
            return session;
        }
        public synchronized void touch(String digest, long now) {
            Session session = sessions.get(digest);
            if (session != null && now < session.expiresAt && now - session.lastSeen < session.idleMillis) {
                session.lastSeen = Math.max(session.lastSeen, now);
            }
        }
        public synchronized void remove(String digest) { sessions.remove(digest); }
        public synchronized void close() { sessions.clear(); }
    }
    static final class Session {
        final AccessControl.Principal principal;
        final String csrf;
        final long expiresAt, idleMillis, credentialExpiresAt;
        final OidcSession oidcSession;
        long lastSeen;
        Session(AccessControl.Principal principal, String csrf, long now, long absoluteMillis, long idleMillis) {
            this(principal,csrf,now,absoluteMillis,idleMillis,Long.MAX_VALUE);
        }
        Session(AccessControl.Principal principal, String csrf, long now, long absoluteMillis, long idleMillis, long credentialExpiresAt) {
            this(principal,csrf,now,absoluteMillis,idleMillis,credentialExpiresAt,null);
        }
        Session(AccessControl.Principal principal, String csrf, long now, long absoluteMillis, long idleMillis,
                long credentialExpiresAt, OidcSession oidcSession) {
            this.principal = principal; this.csrf = csrf; lastSeen = now;
            this.credentialExpiresAt=credentialExpiresAt; expiresAt=Math.min(now+absoluteMillis,credentialExpiresAt);
            this.idleMillis=idleMillis;
            this.oidcSession=oidcSession;
        }
        Map<String,Object> view() {
            Map<String,Object> view = principal.view(); view.put("authentication", "COOKIE"); view.put("csrfToken", csrf);
            view.put("expiresAt", java.time.Instant.ofEpochMilli(expiresAt).toString()); return view;
        }
    }
    record OidcSession(String hash, long admissionExpiresAt,
                       @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                       String sealedMaxKeyTicket) {
        OidcSession(String hash, long admissionExpiresAt) { this(hash, admissionExpiresAt, null); }
    }
    static final class Issued {
        final String id;
        final Session session;
        final boolean rememberBrowser;
        Issued(String id, Session session, boolean rememberBrowser) {
            this.id = id;
            this.session = session;
            this.rememberBrowser = rememberBrowser;
        }
    }
    private final PlatformConfig.Sessions config;
    private final Store store;
    private final Clock clock;
    private final BrowserSessionPolicy policy;
    private final SecureRandom random = new SecureRandom();
    BrowserSessions(PlatformConfig.Sessions config) { this(config, new MemoryStore(config.maximum), Clock.systemUTC()); }
    BrowserSessions(PlatformConfig.Sessions config, Store store, Clock clock) {
        this(config, store, clock, new BrowserSessionPolicy(config, null, null, null));
    }
    BrowserSessions(PlatformConfig.Sessions config, Store store, Clock clock, BrowserSessionPolicy policy) {
        this.config = config;
        this.store = store;
        this.clock = clock;
        this.policy = policy;
    }
    Issued create(AccessControl.Principal principal) {
        return create(principal,Long.MAX_VALUE);
    }
    Issued create(AccessControl.Principal principal,long credentialExpiresAt) {
        return create(principal,credentialExpiresAt,null);
    }
    Issued create(AccessControl.Principal principal,long credentialExpiresAt,OidcSession oidcSession) {
        long now=clock.millis();
        if(credentialExpiresAt<=now)throw new TaskService.Conflict("AUTHORIZATION_CHANGED");
        String id=secret();
        BrowserSessionPolicy.Settings settings = policy.current();
        Session session = new Session(principal, secret(), now, settings.absoluteSeconds() * 1000L,
                settings.idleSeconds() * 1000L, credentialExpiresAt, oidcSession);
        session = store.insert(AccountDirectory.hash(id), session, settings.rememberBrowser());
        return new Issued(id, session, settings.rememberBrowser());
    }
    Issued continueAfterAccountMutation(String oldId, Session old, AccessControl.Principal principal) {
        long now = clock.millis();
        if (old.expiresAt <= now || now - old.lastSeen >= old.idleMillis)
            throw new TaskService.Conflict("AUTHORIZATION_CHANGED");
        var provider = old.oidcSession;
        if (provider != null) {
            // This session has already been authenticated. The store still fences provider logout on insert.
            provider = new OidcSession(provider.hash(), Math.min(old.expiresAt, now + 30_000), provider.sealedMaxKeyTicket());
        }
        revoke(oldId);
        String id = secret();
        var settings = policy.current();
        var session = new Session(principal, old.csrf, now, old.expiresAt - now,
                Math.min(old.idleMillis, settings.idleSeconds() * 1000L), old.expiresAt, provider);
        return new Issued(id, store.insert(AccountDirectory.hash(id), session, settings.rememberBrowser()),
                settings.rememberBrowser());
    }
    Session find(String id) { return valid(id) ? store.find(AccountDirectory.hash(id), clock.millis(), Long.MAX_VALUE) : null; }
    void touch(String id) { if (valid(id)) store.touch(AccountDirectory.hash(id), clock.millis()); }
    void revoke(String id) { if (valid(id)) store.remove(AccountDirectory.hash(id)); }
    private String secret() { byte[] bytes = new byte[32]; random.nextBytes(bytes); return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes); }
    private static boolean valid(String value) { return value != null && value.matches("[A-Za-z0-9_-]{43}"); }
    static boolean csrf(Session session, String value) {
        return session != null && valid(value) && MessageDigest.isEqual(session.csrf.getBytes(StandardCharsets.US_ASCII), value.getBytes(StandardCharsets.US_ASCII));
    }
    String cookieName() { return ConsoleAddress.cookieName("session", config.secureCookie, config.publicPath()); }
    String clearedCookie() { return cookie(null, false, 0); }
    String credentialCookie(Issued issued) {
        long remaining = Math.max(0, issued.session.expiresAt - clock.millis());
        return cookie(issued.id, issued.rememberBrowser, (remaining + 999L) / 1000L);
    }
    private String cookie(String id, boolean rememberBrowser, long seconds) {
        return cookieName() + "=" + (id == null ? "" : id) + "; Path=" + config.publicPath() + "/; HttpOnly; SameSite=Strict" + (config.secureCookie ? "; Secure" : "")
                + (id == null ? "; Max-Age=0" : rememberBrowser ? "; Max-Age=" + seconds : "");
    }
    String cookieId(List<String> headers) {return readCookie(headers,cookieName());}
    static String readCookie(List<String> headers,String name) {
        String found = null;
        if (headers != null) for (String header : headers) for (String part : header.split(";")) {
            String[] pair = part.trim().split("=", 2);
            if (pair.length == 2 && pair[0].equals(name)) { if (found != null) throw new IllegalArgumentException("SESSION_COOKIE_AMBIGUOUS"); found = pair[1]; }
        }
        return found;
    }
    public void close() { store.close(); }
}
