package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.LegacySourceOptionGroup;
import java.util.HashMap;
import java.util.Map;
import java.util.ServiceLoader;

public final class LegacySourceOptionGroups {
    private static final Map<String, LegacySourceOptionGroup<?>> GROUPS = load();

    private LegacySourceOptionGroups() {}

    private static Map<String, LegacySourceOptionGroup<?>> load() {
        var result = new HashMap<String, LegacySourceOptionGroup<?>>();
        for (var group : ServiceLoader.load(LegacySourceOptionGroup.class)) {
            ConnectorProtocol.SPI.requireSupported(group.spiVersion());
            if (!MessageConnectors.productId(group.product()) || group.property() == null
                    || !group.property().matches("[a-z][A-Za-z0-9]{1,63}"))
                throw new IllegalStateException("SOURCE_OPTION_GROUP_INVALID");
            if (result.putIfAbsent(group.property(), group) != null)
                throw new IllegalStateException("SOURCE_OPTION_GROUP_DUPLICATED " + group.property());
        }
        return Map.copyOf(result);
    }

    public static LegacySourceOptionGroup<?> find(String property) { return GROUPS.get(property); }

    public static void validateDocument(JsonNode source) {
        GROUPS.forEach((property, group) -> {
            var options = source.get(property);
            if (options != null && !options.isNull()) group.validateDocument(options);
        });
    }
}
