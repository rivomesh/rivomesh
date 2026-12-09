package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.WorkerDiagnosticProvider;

import java.nio.file.Path;
import java.util.List;
import java.util.ServiceLoader;

/** Product-owned filtering of Worker evidence and recognition of bounded supervisor events. */
public final class WorkerProductDiagnostics {
    private static final List<WorkerDiagnosticProvider> PROVIDERS = ServiceLoader.load(WorkerDiagnosticProvider.class)
            .stream().map(ServiceLoader.Provider::get)
            .peek(provider -> ConnectorProtocol.SPI.requireSupported(provider.spiVersion())).toList();

    private WorkerProductDiagnostics() {}

    static void copyEvidence(String code, JsonNode input, ObjectNode context) {
        for (var provider : PROVIDERS) provider.copyEvidence(code, input, context);
    }

    static boolean observe(String message, Path log) {
        for (var provider : PROVIDERS) {
            String event = provider.event(message);
            if (event == null) continue;
            WorkerDiagnostics.productEvent(log, event, null);
            return true;
        }
        return false;
    }
}
