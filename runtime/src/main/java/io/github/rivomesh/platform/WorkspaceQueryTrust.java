package io.github.rivomesh.platform;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.Model;

import java.io.IOException;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;

/** Reads persisted deployment keys contributed by restricted query connectors. */
final class WorkspaceQueryTrust {
    record Fields(String pathKey, String passwordKey, int order, boolean sharedCertificate) {}
    record Trust(Path path, String password) {
        @Override public String toString() { return "Workspace query trust"; }
    }

    private static final Map<String, Fields> PROFILES = load();
    private final Map<String, String> values = new LinkedHashMap<>();

    boolean accepts(String key) {
        return PROFILES.values().stream().anyMatch(profile -> key.equals(profile.pathKey()) || key.equals(profile.passwordKey()));
    }

    void put(String key, String value) { values.put(key, value); }

    void appendLegacyFields(ObjectNode document) {
        PROFILES.values().stream().sorted(java.util.Comparator.comparingInt(Fields::order)).forEach(profile -> {
            document.put(profile.pathKey(), values.get(profile.pathKey()));
            if (profile.passwordKey() != null) document.put(profile.passwordKey(), values.get(profile.passwordKey()));
        });
    }

    void resolve(Path directory, Consumer<String> protect, UnaryOperator<String> resolve) {
        for (var profile : PROFILES.values()) {
            if (profile.passwordKey() != null) {
                String reference = values.get(profile.passwordKey());
                protect.accept(reference);
                values.put(profile.passwordKey(), resolve.apply(reference));
            }
            String file = values.get(profile.pathKey());
            if (file != null && !file.isBlank()) values.put(profile.pathKey(), directory.resolve(file).normalize().toString());
        }
    }

    void validate() {
        for (var profile : PROFILES.values()) {
            String file = values.get(profile.pathKey());
            if (file == null) continue;
            String password = values.get(profile.passwordKey());
            if (file.isBlank() || file.chars().anyMatch(Character::isISOControl)
                    || profile.passwordKey() != null && (password == null || password.isBlank()))
                throw new IllegalArgumentException("CONNECTION_QUERY_PROFILE_CA_REQUIRED");
        }
    }

    Map<String, Trust> stores() {
        var stores = new LinkedHashMap<String, Trust>();
        PROFILES.forEach((product, profile) -> {
            String file = values.get(profile.pathKey());
            if (file != null && !profile.sharedCertificate()) stores.put(product, new Trust(Path.of(file), values.get(profile.passwordKey())));
        });
        return Map.copyOf(stores);
    }

    Path sharedCertificate() {
        return PROFILES.values().stream().filter(Fields::sharedCertificate).map(profile -> values.get(profile.pathKey()))
                .filter(Objects::nonNull).map(Path::of).findFirst().orElse(null);
    }

    static Path selectCertificate(Path configuredDirectory, String selectedPath, String unavailable) {
        if (configuredDirectory != null) {
            try {
                var directory = configuredDirectory.toRealPath();
                var certificate = Path.of(selectedPath).toRealPath();
                if (certificate.startsWith(directory) && java.nio.file.Files.isRegularFile(certificate)) return certificate;
            } catch (IOException missing) {
                throw new TaskService.Conflict(unavailable);
            }
        }
        throw new TaskService.Conflict(unavailable);
    }

    private static Map<String, Fields> load() {
        try (var input = WorkspaceQueryTrust.class.getResourceAsStream("/META-INF/rivomesh/workspace-query-trust-v1.json")) {
            if (input == null) return Map.of();
            Map<String, Fields> profiles = Model.JSON.readValue(input, new TypeReference<>() {});
            var keys = new java.util.HashSet<String>();
            var order = new java.util.HashSet<Integer>();
            for (var entry : profiles.entrySet()) {
                var profile = entry.getValue();
                if (!entry.getKey().matches("[A-Z][A-Z0-9_]{0,63}") || !order.add(profile.order())
                        || !profile.pathKey().matches("[a-zA-Z][a-zA-Z0-9]{0,95}") || !keys.add(profile.pathKey())
                        || profile.sharedCertificate() != (profile.passwordKey() == null)
                        || profile.passwordKey() != null && (!profile.passwordKey().matches("[a-zA-Z][a-zA-Z0-9]{0,95}")
                           || !keys.add(profile.passwordKey())))
                    throw new IllegalStateException("WORKSPACE_QUERY_TRUST_PROFILE_INVALID");
            }
            if (profiles.values().stream().filter(Fields::sharedCertificate).count() > 1)
                throw new IllegalStateException("WORKSPACE_QUERY_TRUST_PROFILE_INVALID");
            return Map.copyOf(profiles);
        } catch (IOException | NullPointerException invalid) {
            throw new IllegalStateException("WORKSPACE_QUERY_TRUST_PROFILE_INVALID", invalid);
        }
    }
}
