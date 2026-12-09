package io.github.rivomesh.cdc;

import java.io.IOException;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Versioned JDBC family declarations remain readable when an executable provider is absent. */
final class LegacyJdbcFamilies {
    record Descriptor(String product, String engine, String writer, boolean primary, boolean defaultSource,
                      String writerUnavailable, String membersField, Map<String, String> historicalErrors,
                      String archiveErrorPrefix, Set<String> reservedCatalogs, String engineWireId) {}

    private record Profiles(Map<String, Descriptor> products, Map<TargetProduct, Descriptor> primary,
                            Map<TargetProduct, String> writers, Map<TargetProduct, String> wireNames, Descriptor defaultSource) {}

    private static final Profiles INSTALLED = read();

    private LegacyJdbcFamilies() {}

    static TargetProduct engine(String product) {
        var profile = profile(product);
        return profile == null ? null : TargetProduct.valueOf(profile.engine());
    }

    static Descriptor profile(String product) {
        return product == null ? null : INSTALLED.products().get(product);
    }

    static Descriptor defaultSource() { return INSTALLED.defaultSource(); }

    static Set<String> membersFields() {
        return INSTALLED.products().values().stream().map(Descriptor::membersField)
                .filter(java.util.Objects::nonNull).collect(java.util.stream.Collectors.toUnmodifiableSet());
    }

    static String wireName(TargetProduct engine) {
        var primary = INSTALLED.primary().get(engine);
        if (primary != null) return primary.product();
        return INSTALLED.wireNames().getOrDefault(engine, engine.name());
    }

    static boolean internalWireName(String name) {
        return name != null && INSTALLED.wireNames().containsValue(name);
    }

    static String writer(TargetProduct engine) {
        return engine == null ? null : INSTALLED.writers().get(engine);
    }

    private static Profiles read() {
        try (var input = LegacyJdbcFamilies.class.getResourceAsStream("/META-INF/rivomesh/legacy-jdbc-families-v1.json")) {
            if (input == null) return new Profiles(Map.of(), Map.of(), Map.of(), Map.of(), null);
            var products = new HashMap<String, Descriptor>();
            var primary = new EnumMap<TargetProduct, Descriptor>(TargetProduct.class);
            var writers = new EnumMap<TargetProduct, String>(TargetProduct.class);
            var wireNames = new EnumMap<TargetProduct, String>(TargetProduct.class);
            Descriptor defaultSource = null;
            for (Descriptor entry : List.of(Codec.JSON.readValue(input, Descriptor[].class))) {
                var engine = TargetProduct.valueOf(entry.engine());
                if (entry.product() == null || !entry.product().matches("[A-Z][A-Z0-9_]{1,31}")
                        || entry.writer() == null || !entry.writer().matches("[A-Z][A-Z0-9_]{1,31}")
                        || products.putIfAbsent(entry.product(), entry) != null
                        || entry.primary() && primary.putIfAbsent(engine, entry) != null
                        || entry.defaultSource() && defaultSource != null)
                    throw new IllegalStateException("LEGACY_JDBC_FAMILY_INVALID");
                if (entry.defaultSource()) defaultSource = entry;
                if (entry.engineWireId() != null) {
                    String previousWireName = wireNames.putIfAbsent(engine, entry.engineWireId());
                    if (entry.primary() || !entry.engineWireId().matches("[A-Z][A-Z0-9_]{1,31}")
                            || previousWireName != null && !previousWireName.equals(entry.engineWireId()))
                        throw new IllegalStateException("LEGACY_JDBC_FAMILY_INVALID");
                }
                String previous = writers.putIfAbsent(engine, entry.writer());
                if (previous != null && !previous.equals(entry.writer()))
                    throw new IllegalStateException("LEGACY_JDBC_FAMILY_INVALID");
            }
            return new Profiles(Map.copyOf(products), Map.copyOf(primary), Map.copyOf(writers), Map.copyOf(wireNames), defaultSource);
        } catch (IOException | IllegalArgumentException invalid) {
            throw new IllegalStateException("LEGACY_JDBC_FAMILY_INVALID", invalid);
        }
    }
}
