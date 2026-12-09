package io.github.rivomesh.platform;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.SavedConnectionCommand;

import java.util.Map;
import java.util.ServiceLoader;
import java.util.stream.Collectors;

/** Installs saved-connection commands contributed by connector providers. */
final class SavedConnectionOperations {
    private static final Map<String, SavedConnectionCommand.Handler> OPERATIONS = ServiceLoader.load(SavedConnectionCommand.class).stream()
            .map(ServiceLoader.Provider::get)
            .peek(provider -> ConnectorProtocol.SPI.requireSupported(provider.spiVersion()))
            .flatMap(provider -> provider.operations().stream())
            .collect(Collectors.toUnmodifiableMap(SavedConnectionCommand.Operation::name, SavedConnectionCommand.Operation::handler));

    private SavedConnectionOperations() {}

    static SavedConnectionCommand.Handler find(String operation) { return OPERATIONS.get(operation); }
}
