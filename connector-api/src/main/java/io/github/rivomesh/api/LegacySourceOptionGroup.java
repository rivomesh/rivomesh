package io.github.rivomesh.api;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.Map;

/** Additional V1 source option objects and their contribution to the durable task identity. */
public interface LegacySourceOptionGroup<T> {
    default int spiVersion() { return ConnectorProtocol.SPI.version(); }
    String product();
    String property();
    String mismatchedSourceCode();
    Class<T> optionsType();
    default void validateDocument(JsonNode options) {}
    default Map<String, Object> identity(JsonNode options, String expectedVersion) { return Map.of(); }
}
