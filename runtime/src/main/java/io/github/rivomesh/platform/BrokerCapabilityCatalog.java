package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import io.github.rivomesh.api.ConnectorCapability.Role;

import java.io.IOException;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** Compatibility evidence for brokers that use the existing task profiles. */
final class BrokerCapabilityCatalog {
    record Profile(String version, String topology) {}
    record Entry(String product, Role role, int order, boolean afterProviderProfiles, String note, String noteZh,
                 List<Profile> profiles, String receiptReview, String gapNotification, String transportSecurity) {}

    private static final List<Entry> ENTRIES = load();

    private BrokerCapabilityCatalog() {}

    static List<Entry> entries() { return ENTRIES; }

    private static List<Entry> load() {
        try (var input = BrokerCapabilityCatalog.class.getResourceAsStream("/META-INF/rivomesh/broker-capabilities-v1.json")) {
            if (input == null) throw new IllegalStateException("BROKER_CAPABILITY_CATALOG_MISSING");
            var records = Model.JSON.readValue(input, Entry[].class);
            Set<String> roles = new HashSet<>();
            Set<Integer> order = new HashSet<>();
            for (var entry : records) {
                if (entry.product() == null || !entry.product().matches("[A-Z][A-Z0-9_]{0,31}")
                        || entry.role() != Role.SOURCE && entry.role() != Role.SINK
                        || entry.profiles() == null || entry.profiles().isEmpty()
                        || !roles.add(entry.product() + ":" + entry.role()) || !order.add(entry.order()))
                    throw new IllegalStateException("BROKER_CAPABILITY_CATALOG_INVALID");
            }
            return Arrays.stream(records).sorted(Comparator.comparingInt(Entry::order)).toList();
        } catch (IOException invalid) {
            throw new IllegalStateException("BROKER_CAPABILITY_CATALOG_INVALID", invalid);
        }
    }
}
