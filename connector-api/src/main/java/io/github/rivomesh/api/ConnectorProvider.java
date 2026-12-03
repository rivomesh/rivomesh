package io.github.rivomesh.api;

import io.github.rivomesh.cdc.ConfirmedPublisher;

import java.util.List;
import java.util.Map;
import java.util.Set;

/** Startup-discovered confirmed message destination. The host owns journal and lease operations. */
public interface ConnectorProvider {
    record Option(String key, String label, String labelZh, boolean required, String defaultValue,
                  boolean physicalIdentity) {}

    record Profile(String product, String name, String profile, String logoResource, List<Option> options) {
        public Profile { options = List.copyOf(options); }
    }

    record Settings(String endpoint, String username, String credential, String token, List<String> fallbackEndpoints,
                    Set<String> namespaces, Map<String,String> options, int connectTimeoutMillis,
                    int requestTimeoutMillis, boolean autoCreate) {
        public Settings {
            fallbackEndpoints = List.copyOf(fallbackEndpoints);
            namespaces = Set.copyOf(namespaces);
            options = Map.copyOf(options);
        }
        @Override public String toString() { return "Connector settings"; }
    }

    default int spiVersion() { return ConnectorProtocol.SPI.version(); }
    Profile profile();

    /** Pure validation. The connection can be saved independently of any task options. */
    void validateConnection(String endpoint, String username, String credential);

    /** Pure task-specific validation. */
    void validate(Settings settings);

    /** Stable admission key, shared by tasks referring to the same physical output. */
    String destinationKey(Settings settings);

    /** Read-only broker verification. An unbound connection has no namespaces. */
    void probe(Settings settings) throws Exception;

    ConfirmedPublisher open(Settings settings, String binding) throws Exception;
}
