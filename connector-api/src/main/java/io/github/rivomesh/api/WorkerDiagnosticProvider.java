package io.github.rivomesh.api;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

/** Filters projectable Worker evidence and identifies product supervisor events. */
public interface WorkerDiagnosticProvider {
    default int spiVersion() { return ConnectorProtocol.SPI.version(); }

    void copyEvidence(String code, JsonNode input, ObjectNode context);

    default String event(String message) { return null; }

    static void copyText(JsonNode input, ObjectNode output, String field, String pattern) {
        String value = input.path(field).textValue();
        if (value != null && value.matches(pattern)) output.put(field, value);
    }
}
