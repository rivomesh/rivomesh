package io.github.rivomesh.api;

import io.github.rivomesh.cdc.SourceAdapter;

import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

/** A message source owns its resource identity, native position and broker acknowledgments. */
public interface MessageSourceProvider {
    String KIND = "MESSAGE_SOURCE";

    /** Canonical decimal sequence shared by brokers. Each adapter owns its error and ordering rules. */
    static long parseSequence(String value, Supplier<IllegalArgumentException> invalid) {
        if (value == null || !value.matches("0|[1-9][0-9]{0,18}")) throw invalid.get();
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException overflow) {
            throw invalid.get();
        }
    }

    /** Declares a product's stable configuration profile and the namespace of captured events. */
    record Profile(String name, String id, String namespace, String logoResource, List<ConnectorProvider.Option> options) {
        public Profile { options = List.copyOf(options); }
    }

    record Login(String endpoint, String username, String credential, List<String> fallbackEndpoints, String brokerCa) {
        public Login(String endpoint, String username, String credential, List<String> fallbackEndpoints) {
            this(endpoint, username, credential, fallbackEndpoints, null);
        }
        public Login { fallbackEndpoints = List.copyOf(fallbackEndpoints); }
        @Override public String toString() { return "Message source login"; }
    }

    record Settings(Login login, String sourceId, Map<String, String> options) {
        public Settings { options = Map.copyOf(options); }
        @Override public String toString() { return "Message source settings"; }
    }

    default int spiVersion() { return ConnectorProtocol.SPI.version(); }
    String product();
    default Profile profile() { return null; }
    default NativeSnapshotProvider.CatalogEvidence catalogEvidence() { return null; }
    /** Canonical endpoint used when preserving a legacy physical source identifier. */
    default String sourceAddressKey(String endpoint) { return endpoint; }

    void validateLogin(Login login);
    /** Validates a saved connection whose broker settings include more than an endpoint and credentials. */
    default void validateConnection(Settings settings) { validateLogin(settings.login()); }
    void validate(Settings settings);
    default void validateTask(Settings settings, TaskScope.Source scope) { validate(settings); }
    void probe(Login login) throws Exception;
    default void probeConnection(Settings settings) throws Exception { probe(settings.login()); }
    List<String> resources(Login login) throws Exception;

    /** Task resources must be specified by the caller. This does not disable directory browsing. */
    interface ExplicitResources extends MessageSourceProvider {
        @Override default List<String> resources(Login login) { return List.of(); }
    }

    @FunctionalInterface
    interface Probe {
        void run() throws Exception;

        static String status(Probe action, java.util.function.Function<Exception, String> onFailure) {
            try {
                action.run();
                return "CONNECTION_REACHABLE";
            } catch (Exception failure) {
                return onFailure.apply(failure);
            }
        }

        static String failure(Exception cause) {
            return cause instanceof IllegalArgumentException || cause instanceof IllegalStateException
                    ? "CONNECTION_PROFILE_MISMATCH" : "CONNECTION_PROBE_FAILED";
        }
    }

    /** Uses the saved role options without requiring a task resource. */
    default String probeStatus(Settings settings) { return probeStatus(settings.login()); }

    default String probeStatus(Login login) {
        return Probe.status(() -> probe(login), Probe::failure);
    }

    record Endpoint(String uri, String host, int port, String path, boolean tls) {}

    /** Describe the original failover endpoints for a V1 connection stored as a single value. */
    default List<Endpoint> connectionEndpoints(String endpoint) {
        throw new IllegalArgumentException("MESSAGE_SOURCE_ENDPOINT_PROFILE_UNAVAILABLE");
    }

    record CatalogResource(String name, boolean internal) {}

    default List<CatalogResource> catalogResources(Settings settings) throws Exception {
        return resources(settings.login()).stream().map(name -> new CatalogResource(name, false)).toList();
    }

    default String catalogFailureCode(Throwable failure) { return null; }

    record ResourcePage(String after, int limit) {}

    default boolean validResourceName(String name) { return name != null; }

    default List<String> browse(Login login, ResourcePage page) throws Exception {
        return resources(login).stream().filter(this::validResourceName).distinct().sorted()
                .filter(name -> page.after() == null || name.compareTo(page.after()) > 0).limit(page.limit()).toList();
    }

    final class CatalogFailure extends IllegalStateException {
        public CatalogFailure(String code) { super(code); }
    }
    SourceAdapter open(Settings settings, String pipelineId, String generation) throws Exception;
}
