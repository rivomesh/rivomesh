package io.github.rivomesh.cdc;

import io.github.rivomesh.api.MysqlWireProfile;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.stream.Collectors;

/** Resolves native MySQL-wire profiles independently of variant and base-server adapters. */
public final class MysqlWireProfiles {
    private static final Map<String, MysqlWireProfile> PROVIDERS = ServiceLoader.load(MysqlWireProfile.class).stream()
            .map(ServiceLoader.Provider::get).collect(Collectors.toUnmodifiableMap(MysqlWireProfile::product, p -> p));
    private static final Set<String> LEGACY = legacyProducts();

    private MysqlWireProfiles() {}

    public static boolean legacy(String product) { return product != null && LEGACY.contains(product); }

    public static MysqlWireProfile find(String product) { return product == null ? null : PROVIDERS.get(product); }

    public static MysqlWireProfile require(String product) {
        var profile = find(product);
        if (profile == null) throw new IllegalStateException("MYSQL_WIRE_PROFILE_NOT_INSTALLED");
        return profile;
    }

    public static boolean mysqlWire(String product) {
        return "MYSQL".equals(product) || MysqlVariantProfile.known(product) || legacy(product);
    }

    private static Set<String> legacyProducts() {
        try (var input = MysqlWireProfiles.class.getResourceAsStream("/META-INF/rivomesh/mysql-wire-v1.json")) {
            return input == null ? Set.of() : Set.copyOf(List.of(Codec.JSON.readValue(input, String[].class)));
        } catch (IOException invalid) {
            throw new IllegalStateException("MYSQL_WIRE_PROFILE_INVALID", invalid);
        }
    }
}
