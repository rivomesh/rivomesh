package io.github.rivomesh;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.cdc.LegacyOptionShape;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.api.DatabaseSourceProvider.CaptureWizard;
import io.github.rivomesh.api.DatabaseSourceProvider.ObjectScope;

import java.io.IOException;
import java.lang.reflect.Field;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/** Resolves persisted source option groups and identity fields independently of module installation. */
public final class DatabaseSourceV1 {
    private record Descriptor(String product, String optionsGroup, boolean sharedJdbc, boolean urlOnly, List<String> compatibleProducts, boolean legacyTargetAdmission,
                              boolean legacyCompatibilityAlias,
                              String optionsMismatchCode, String historicalStartOption, String historicalTargetMismatchCode,
                              TargetAdmission targetAdmission,
                              Map<String, String> identity, Set<String> identityOmitNull, Map<String, String> identityFlags, Map<String, String> identitySets,
                              String selectedTables, String diagnosticEndpoint, LegacyOptionShape optionShape,
                              String incompatibleHistoricalOption, boolean historicalPreview,
                              Map<String, String> historicalIdentity, ResourceClaim resourceClaim,
                              Map<String, String> positionStatus, boolean requiresOpenedJournalIdentity,
                              Map<String, CaptureWizard> captureWizards, Map<String, ObjectScope> objectScopes,
                              Map<String, List<String>> wizardTargets, SavedEndpoints savedEndpoints,
                              Set<String> legacyJournalTables, Set<String> publicErrors) {}

    public record SavedEndpoints(String auxiliaryReference, String auxiliaryOption, String primaryOption,
                                 String referenceMismatchCode, String observedVersionPattern, Integer versionPrefixLength) {
        public List<String> options() { return List.of(auxiliaryOption, primaryOption); }

        public String versionFromObservation(String version) {
            return observedVersionPattern != null && versionPrefixLength != null && version.matches(observedVersionPattern)
                    ? version.substring(0, versionPrefixLength) : null;
        }
    }

    private record TargetAdmission(Set<String> engines, boolean standardJdbc, boolean catalogWriter,
                                   boolean analytical, boolean messaging, Boolean allowVendorPeers, String refusal) {}

    private record ResourceClaim(String prefix, String when, List<String> values, String collisionCode) {}

    record Profile(Descriptor descriptor, Field optionsField, LegacyOptionShape shape) {
        String optionsGroup() { return descriptor.sharedJdbc() ? "jdbc" : descriptor.optionsGroup(); }

        Object optionsObject(Config.Source source) {
            if (descriptor.urlOnly()) return source.legacyJdbcSource(optionsGroup());
            if (shape != null) return source.structuredSourceOptions(optionsGroup());
            try {
                return optionsField.get(source);
            } catch (IllegalAccessException invalid) {
                throw new IllegalStateException("DATABASE_SOURCE_V1_CATALOG_INVALID", invalid);
            }
        }

        JsonNode options(Config.Source source) {
            return Model.JSON.valueToTree(optionsObject(source));
        }

        List<String> selectedTables(Config.Source source) {
            if (descriptor.selectedTables() == null) return List.of();
            var tables = new java.util.ArrayList<String>();
            options(source).path(descriptor.selectedTables()).forEach(table -> tables.add(table.textValue()));
            return List.copyOf(tables);
        }

        void validateTargets(PipelineConfig config) {
            var rule = descriptor.targetAdmission();
            if (rule == null) return;
            for (var target : config.targets) {
                if (target == null || target.product == null) continue;
                var engine = target.product;
                if (rule.engines().contains(engine.wireId()) || rule.engines().contains(target.productId())
                        || rule.standardJdbc() && engine == io.github.rivomesh.cdc.TargetProduct.PROVIDED_JDBC
                        || rule.catalogWriter() && engine.catalogWriter()
                        || rule.analytical() && io.github.rivomesh.cdc.AnalyticalTargets.legacy(target.productId())
                        || rule.messaging() && engine.messaging()
                        || !Boolean.FALSE.equals(rule.allowVendorPeers())
                           && io.github.rivomesh.cdc.JdbcVendorProfiles.acceptsSource(target.productId(), descriptor.product()))
                    continue;
                throw new IllegalArgumentException(rule.refusal());
            }
        }

        boolean configures(String product) {
            return descriptor.product().equals(product);
        }

        boolean owns(String product) {
            return configures(product) && !descriptor.legacyCompatibilityAlias();
        }

        boolean historicalStart(Config.Source source, String product) {
            return owns(product) && descriptor.historicalStartOption() != null
                    && options(source).hasNonNull(descriptor.historicalStartOption());
        }

        String historicalTargetMismatchCode() { return descriptor.historicalTargetMismatchCode(); }

        boolean historicalSettingsAllowed(Config.Source source) {
            var option = descriptor.incompatibleHistoricalOption();
            return option == null || !options(source).hasNonNull(option);
        }

        boolean historicalPreview() { return descriptor.historicalPreview(); }

        String diagnosticEndpoint(Config.Source source) {
            var json = options(source);
            String path = descriptor.diagnosticEndpoint();
            return (path == null ? json.path("url") : json.at(path)).textValue();
        }

        void normalize(Config.Source source, String start, Map<String, String> values) {
            if (start == null && values.isEmpty()) return;
            var patch = Model.JSON.createObjectNode();
            if (start != null) patch.put(descriptor.historicalStartOption(), start);
            values.forEach(patch::put);
            if (shape != null) {
                ((ObjectNode) optionsObject(source)).setAll(patch);
                return;
            }
            try {
                Model.JSON.readerForUpdating(optionsObject(source)).readValue(patch);
            } catch (IOException invalid) {
                throw new IllegalStateException("DATABASE_SOURCE_V1_OPTIONS_INVALID", invalid);
            }
        }

        void addIdentity(Config.Source source, String product, Map<String, Object> identity) {
            JsonNode options = options(source);
            identity.put("sourceType", product);
            identity.put("sourceDatabase", source.database);
            if (descriptor.sharedJdbc()) {
                identity.put("sourceUrl", options.path("url").textValue());
                return;
            }
            descriptor.identity().forEach((key, option) -> {
                String value = (option.startsWith("/") ? options.at(option) : options.path(option)).textValue();
                if (value != null || descriptor.identityOmitNull() == null || !descriptor.identityOmitNull().contains(key))
                    identity.put(key, value);
            });
            if (descriptor.identitySets() != null)
                descriptor.identitySets().forEach((key, option) -> {
                    var members = new java.util.TreeSet<String>();
                    options.path(option).forEach(member -> members.add(member.textValue()));
                    identity.put(key, members);
                });
            descriptor.identityFlags().forEach((key, option) -> {
                if (options.path(option).asBoolean()) identity.put(key, true);
            });
            if (owns(product) && descriptor.historicalStartOption() != null && options.hasNonNull(descriptor.historicalStartOption()))
                descriptor.historicalIdentity().forEach((key, option) -> {
                    String value = options.path(option).textValue();
                    if (value != null || descriptor.identityOmitNull() == null || !descriptor.identityOmitNull().contains(key))
                        identity.put(key, value);
                });
        }
    }

    private static final Map<String, Profile> BY_PRODUCT = load();
    private static final List<Profile> PROFILES = BY_PRODUCT.values().stream().distinct().toList();

    public static boolean publicError(String code) {
        return code != null && PROFILES.stream().anyMatch(profile ->
                profile.descriptor().publicErrors() != null && profile.descriptor().publicErrors().contains(code));
    }

    private DatabaseSourceV1() {}

    static Profile find(String product) { return product == null ? null : BY_PRODUCT.get(product); }

    public static String optionsGroupFor(String product) {
        var profile = find(product);
        return profile == null ? null : profile.optionsGroup();
    }

    public static SavedEndpoints savedEndpoints(String product) {
        var profile = find(product);
        return profile == null ? null : profile.descriptor().savedEndpoints();
    }

    public static Set<String> auxiliaryReferenceFields() {
        return PROFILES.stream().map(profile -> profile.descriptor().savedEndpoints()).filter(Objects::nonNull)
                .map(SavedEndpoints::auxiliaryReference).collect(Collectors.toUnmodifiableSet());
    }

    public static Set<String> sourceCredentialPaths() {
        return PROFILES.stream().filter(profile -> profile.descriptor().savedEndpoints() != null)
                .flatMap(profile -> profile.descriptor().savedEndpoints().options().stream()
                        .map(option -> "/source/" + profile.optionsGroup() + "/" + option + "/password"))
                .collect(Collectors.toUnmodifiableSet());
    }

    public static java.util.stream.Stream<String> legacyJournalTables() {
        return PROFILES.stream().map(profile -> profile.descriptor().legacyJournalTables())
                .filter(Objects::nonNull).flatMap(Set::stream);
    }

    static boolean urlOnlyGroup(String group) {
        return PROFILES.stream().anyMatch(profile -> profile.descriptor().urlOnly() && profile.optionsGroup().equals(group));
    }

    static LegacyOptionShape optionShape(String group) {
        return PROFILES.stream().filter(profile -> profile.optionsGroup().equals(group)
                && profile.shape() != null)
                .findFirst().map(Profile::shape).orElse(null);
    }

    public static Set<String> urlOptionGroups() {
        return PROFILES.stream().map(profile -> profile.optionsGroup())
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
    }

    public static boolean sharesJdbcOptions(String product) {
        var profile = find(product);
        return profile != null && profile.descriptor().sharedJdbc();
    }

    static boolean legacyTargetAdmission(String product) {
        var profile = find(product);
        return profile != null && profile.descriptor().legacyTargetAdmission();
    }

    static boolean configuredSource(String product) {
        var profile = find(product);
        return profile != null && profile.configures(product);
    }

    public static boolean ownsOptions(String product) {
        var profile = find(product);
        return profile != null && profile.owns(product);
    }

    public static CaptureWizard captureWizard(String product) {
        var profile = find(product);
        return profile == null || profile.descriptor().captureWizards() == null
                ? null : profile.descriptor().captureWizards().get(product);
    }

    public static ObjectScope objectScope(String product) {
        var profile = find(product);
        return profile == null || profile.descriptor().objectScopes() == null
                ? null : profile.descriptor().objectScopes().get(product);
    }

    public static List<String> wizardTargets(String product) {
        var profile = find(product);
        return profile == null || profile.descriptor().wizardTargets() == null
                ? null : profile.descriptor().wizardTargets().get(product);
    }

    public static boolean requiresOpenedJournalIdentity(String product) {
        var profile = find(product);
        return profile != null && profile.descriptor().requiresOpenedJournalIdentity();
    }

    public static String resourceClaim(Config.Source source, String product) {
        var profile = find(product);
        if (profile == null || !profile.owns(product) || profile.descriptor().resourceClaim() == null) return null;
        var rule = profile.descriptor().resourceClaim();
        JsonNode options = profile.options(source);
        if (!options.hasNonNull(rule.when())) return null;
        return rule.prefix() + "\n" + rule.values().stream().map(option -> Objects.toString(options.path(option).textValue()))
                .collect(Collectors.joining("\n"));
    }

    public static String resourceCollision(String product) {
        var profile = find(product);
        if (profile == null || !profile.owns(product) || profile.descriptor().resourceClaim() == null) return null;
        return profile.descriptor().resourceClaim().collisionCode();
    }

    public static void addPositionStatus(SourcePosition position, Map<String, Object> status) {
        String product = position.getSourceType();
        var profile = find(product);
        if (profile == null || !profile.owns(product) || profile.descriptor().positionStatus() == null) return;
        profile.descriptor().positionStatus().forEach((key, option) -> status.put(key, position.getPayload().get(option)));
    }

    static void validateOptions(Config.Source source, String product) {
        var configured = find(product);
        for (var profile : PROFILES) {
            if (!profile.descriptor().sharedJdbc()
                    && (configured == null || !profile.optionsGroup().equals(configured.optionsGroup()))
                    && profile.optionsObject(source) != null)
                throw new IllegalArgumentException(profile.descriptor().optionsMismatchCode());
        }
    }

    private static Map<String, Profile> load() {
        try (var resource = DatabaseSourceV1.class.getResourceAsStream("/META-INF/rivomesh/database-source-v1.json")) {
            if (resource == null) throw new IllegalStateException("DATABASE_SOURCE_V1_CATALOG_MISSING");
            var profiles = new HashMap<String, Profile>();
            var descriptors = Model.JSON.readValue(resource, Descriptor[].class);
            var shapes = new HashMap<String, LegacyOptionShape>();
            for (var descriptor : descriptors) {
                if (descriptor.optionShape() == null) continue;
                String group = descriptor.optionsGroup();
                if (descriptor.urlOnly() || descriptor.sharedJdbc() || group == null
                        || !group.matches("[a-z][a-zA-Z0-9]{0,63}")
                        || shapes.putIfAbsent(group, descriptor.optionShape()) != null)
                    throw new IllegalStateException("DATABASE_SOURCE_V1_CATALOG_INVALID");
            }
            for (var descriptor : descriptors) {
                String group = descriptor.sharedJdbc() ? "jdbc" : descriptor.optionsGroup();
                if (descriptor.urlOnly() && (descriptor.sharedJdbc() || group == null
                        || !group.matches("[a-z][a-zA-Z0-9]{0,63}") || descriptor.historicalStartOption() != null))
                    throw new IllegalStateException("DATABASE_SOURCE_V1_CATALOG_INVALID");
                var shape = shapes.get(group);
                if (shape != null && descriptor.urlOnly()) throw new IllegalStateException("DATABASE_SOURCE_V1_CATALOG_INVALID");
                var profile = new Profile(descriptor, descriptor.urlOnly() || shape != null
                        ? null : Config.Source.class.getField(group), shape);
                register(profiles, descriptor.product(), profile);
                for (String product : descriptor.compatibleProducts()) register(profiles, product, profile);
            }
            return Map.copyOf(profiles);
        } catch (IOException | ReflectiveOperationException invalid) {
            throw new IllegalStateException("DATABASE_SOURCE_V1_CATALOG_INVALID", invalid);
        }
    }

    private static void register(Map<String, Profile> profiles, String product, Profile profile) {
        if (!io.github.rivomesh.cdc.MessageConnectors.productId(product)
                || profiles.putIfAbsent(product, profile) != null)
            throw new IllegalStateException("DATABASE_SOURCE_V1_CATALOG_INVALID");
    }
}
