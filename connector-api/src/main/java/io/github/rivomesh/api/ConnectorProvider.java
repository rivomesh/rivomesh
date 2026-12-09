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
    default NativeSnapshotProvider.CatalogEvidence catalogEvidence() { return null; }
    /** Optional pairing declaration for snapshot-plus-incremental message publication with a local journal. */
    default TaskScope.Pairing taskPairing() { return null; }

    /** Pure validation. The connection can be saved independently of any task options. */
    void validateConnection(String endpoint, String username, String credential);

    /** Pure task-specific validation. */
    void validate(Settings settings);

    /** Validation for a task whose V1 fields have already been projected to this provider. */
    default void validateLegacyTask(Settings settings) { validate(settings); }

    /** Stable admission key, shared by tasks referring to the same physical output. */
    String destinationKey(Settings settings);

    /** Every physical resource name claimed by one legacy task, including partitions and failover endpoints. */
    default List<String> destinationClaims(Settings settings) { return List.of(destinationKey(settings)); }

    /** Read-only broker verification. An unbound connection has no namespaces. */
    void probe(Settings settings) throws Exception;

    /** Classify one driver exception from a destination probe into a public connection status. */
    default String probeFailureCode(Throwable failure) { return null; }

    /** Stable logical claim keys used by the host's distributed admission transaction. */
    record Reservation(String destinationClaim, List<String> namespaceClaims) {
        public Reservation { namespaceClaims = List.copyOf(namespaceClaims); }
    }

    default boolean reservedDestination(String destination) { return false; }

    default Reservation reservation(String destination, Set<String> namespaces) { return null; }

    default boolean supportsReservedAddition(Settings settings) { return false; }

    enum DestinationVacancy { VACANT, DESTINATION_EXISTS, NAMESPACE_EXISTS, UNVERIFIED }

    /** A bounded read-only check for the optional reserved-destination workflow. */
    default DestinationVacancy inspectVacancy(Settings settings, long deadlineNanos) {
        return DestinationVacancy.UNVERIFIED;
    }

    default DestinationVacancy inspectReservedVacancy(Settings settings, long deadlineNanos) {
        return DestinationVacancy.UNVERIFIED;
    }

    /** V1 fields used by built-in profiles that predate descriptor-driven task options. */
    default void validateLegacyEndpoint(String endpoint) {}

    default void validateLegacyDestination(String endpoint, String destination, List<String> fallbackEndpoints) {}

    /** Maps the configured destination name to the resource owned by one task binding. */
    default String physicalDestination(String configuredName, String binding) { return configuredName; }

    /** Validates a saved role option independently of the task. */
    default boolean validConnectionOption(String key, String value) { return false; }

    /** Validates and normalizes a broker control endpoint. */
    default String controlEndpointAddress(String endpoint) {
        throw new IllegalArgumentException("MESSAGE_CONNECTOR_OPTION_UNKNOWN");
    }

    /** Optional stable address identity for comparing configurations that refer to the same endpoint. */
    default String destinationAddressKey(String endpoint) { return null; }

    default boolean legacyNamespaceValid(String destination, String namespace) {
        return namespace.matches("[A-Za-z][A-Za-z0-9_]{0,62}");
    }

    ConfirmedPublisher open(Settings settings, String binding) throws Exception;
}
