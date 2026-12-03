package io.github.rivomesh.api;

import io.github.rivomesh.cdc.SourceAdapter;

import java.util.List;
import java.util.Map;

/** A message source owns its resource identity, native position and broker acknowledgments. */
public interface MessageSourceProvider {
    record Login(String endpoint, String username, String credential, List<String> fallbackEndpoints) {
        public Login { fallbackEndpoints = List.copyOf(fallbackEndpoints); }
        @Override public String toString() { return "Message source login"; }
    }

    record Settings(Login login, String sourceId, Map<String, String> options) {
        public Settings { options = Map.copyOf(options); }
        @Override public String toString() { return "Message source settings"; }
    }

    default int spiVersion() { return ConnectorProtocol.SPI.version(); }
    String product();
    void validateLogin(Login login);
    void validate(Settings settings);
    void probe(Login login) throws Exception;
    List<String> resources(Login login) throws Exception;
    SourceAdapter open(Settings settings, String pipelineId, String generation) throws Exception;
}
