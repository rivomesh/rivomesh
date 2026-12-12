package io.github.rivomesh.platform;

import io.github.rivomesh.Model;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.time.Clock;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;

/** Standalone OIDC secrets and single-use authorization attempts. */
final class LocalOidcSettings implements OidcBrowserLogin.AttemptStore {
    private final Path keyPath;
    private final Clock clock;
    private final Map<String, Long> attempts = new HashMap<>();
    private ControlCipher cipher;

    LocalOidcSettings(Path directory, Clock clock) {
        keyPath = directory.resolve("oidc.key");
        this.clock = clock;
    }

    synchronized ControlCipher cipher(boolean create) throws IOException {
        if (cipher != null) return cipher;
        if (Files.isSymbolicLink(keyPath)) throw new IOException("OIDC_KEY_INVALID");
        if (create && !Files.exists(keyPath, LinkOption.NOFOLLOW_LINKS)) {
            byte[] key = new byte[32];
            new SecureRandom().nextBytes(key);
            PrivateFiles.write(keyPath, Base64.getEncoder().encode(key));
        }
        String key = new String(PrivateFiles.read(keyPath, 128), StandardCharsets.US_ASCII);
        cipher = new ControlCipher(key, "local", "oidc");
        return cipher;
    }

    RatisManagedAccess.Provider read(String sealed) throws IOException {
        if (sealed == null) return null;
        return Model.JSON.readValue(cipher(false).open("provider", sealed), RatisManagedAccess.Provider.class);
    }

    String seal(RatisManagedAccess.Provider provider) throws IOException {
        return cipher(true).seal("provider", Model.JSON.writeValueAsString(provider));
    }

    synchronized void resetAttempts() {
        attempts.clear();
    }

    @Override public synchronized void beginOidc(String hash, long lifetime) {
        long now = clock.millis();
        attempts.values().removeIf(expiry -> expiry <= now);
        if (attempts.size() >= 1000) throw new OidcBrowserLogin.Unavailable();
        if (attempts.putIfAbsent(hash, now + lifetime) != null) throw new OidcBrowserLogin.Denied();
    }

    @Override public synchronized boolean consumeOidc(String hash) {
        Long expiry = attempts.remove(hash);
        return expiry != null && clock.millis() < expiry;
    }
}
