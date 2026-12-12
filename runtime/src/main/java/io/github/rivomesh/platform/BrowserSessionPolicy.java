package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.Model;

import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

final class BrowserSessionPolicy {
    private static final String KEY = "security/browser-session-policy";

    record Settings(String revision, boolean rememberBrowser, int idleSeconds, int absoluteSeconds) {
        Settings {
            if (revision == null || !revision.matches("[a-z0-9-]{36,64}") || idleSeconds < 30
                    || idleSeconds > 86400 || absoluteSeconds < idleSeconds || absoluteSeconds > 604800)
                throw new IllegalArgumentException("SESSION_LIMITS_INVALID");
        }

        boolean sameLimits(Settings other) {
            return rememberBrowser == other.rememberBrowser && idleSeconds == other.idleSeconds
                    && absoluteSeconds == other.absoluteSeconds;
        }
    }

    private final Settings defaults;
    private final Path file;
    private final RatisControlStore ratis;
    private final Runnable confirmRatis;

    BrowserSessionPolicy(PlatformConfig.Sessions config, Path file, RatisControlStore ratis,
                         Runnable confirmRatis) {
        String key = config.rememberBrowser + ":" + config.idleSeconds + ":" + config.absoluteSeconds;
        defaults = new Settings(AccountDirectory.hash(key), config.rememberBrowser, config.idleSeconds,
                config.absoluteSeconds);
        this.file = file;
        this.ratis = ratis;
        this.confirmRatis = confirmRatis;
    }

    Settings current() {
        try {
            if (ratis != null) {
                confirmRatis.run();
                return settings(ratis.value(KEY));
            }
            return local();
        } catch (IOException failure) {
            throw new ControlStore.Unavailable(failure);
        }
    }

    Map<String, Object> view(Settings settings) {
        return Map.of("revision", settings.revision(), "rememberBrowser", settings.rememberBrowser(),
                "idleSeconds", settings.idleSeconds(), "absoluteSeconds", settings.absoluteSeconds(),
                "editable", file != null || ratis != null);
    }

    synchronized Settings update(JsonNode input, RatisControlStore.Change authorization) {
        if (file == null && ratis == null) throw new TaskService.Conflict("SESSION_POLICY_DEPLOYMENT_ONLY");
        if (!input.isObject() || input.size() != 4 || !input.path("expectedRevision").isTextual()
                || !input.path("rememberBrowser").isBoolean()
                || !validNumber(input.path("idleSeconds")) || !validNumber(input.path("absoluteSeconds")))
            throw new IllegalArgumentException("SESSION_LIMITS_INVALID");
        Settings requested = new Settings(UUID.randomUUID().toString(), input.get("rememberBrowser").booleanValue(),
                input.get("idleSeconds").intValue(), input.get("absoluteSeconds").intValue());
        String expected = input.get("expectedRevision").textValue();
        try {
            if (ratis == null) {
                Settings current = local();
                if (current.sameLimits(requested)) return current;
                expect(current, expected);
                PrivateFiles.write(file, Model.JSON.writeValueAsBytes(requested));
                return requested;
            }
            confirmRatis.run();
            var value = ratis.value(KEY);
            Settings current = settings(value);
            if (current.sameLimits(requested)) return current;
            expect(current, expected);
            var change = new RatisControlStore.Change(KEY, value.revision(), Model.JSON.writeValueAsString(requested));
            var changes = new ArrayList<>(List.of(change));
            if (authorization != null) changes.add(authorization);
            var result = ratis.mutate(new RatisControlStore.Mutation(UUID.randomUUID(), changes));
            if (result.status() != RatisControlStore.Status.APPLIED) {
                if (authorization != null && ratis.value(authorization.key()).revision() != authorization.expectedRevision())
                    throw new TaskService.Conflict("AUTHORIZATION_CHANGED");
                throw new TaskService.Conflict("SESSION_POLICY_CHANGED");
            }
            return requested;
        } catch (IOException failure) {
            throw new ControlStore.Unavailable(failure);
        }
    }

    private static boolean validNumber(JsonNode number) {
        return number.isIntegralNumber() && number.canConvertToInt();
    }

    private static void expect(Settings current, String expected) {
        if (!current.revision().equals(expected)) throw new TaskService.Conflict("SESSION_POLICY_CHANGED");
    }

    private Settings local() throws IOException {
        if (file == null) return defaults;
        try { return Model.JSON.readValue(PrivateFiles.read(file, 512), Settings.class); }
        catch (NoSuchFileException absent) { return defaults; }
    }

    private Settings settings(RatisControlStore.Value value) throws IOException {
        return value.revision() == 0 ? defaults : Model.JSON.readValue(value.value(), Settings.class);
    }
}
