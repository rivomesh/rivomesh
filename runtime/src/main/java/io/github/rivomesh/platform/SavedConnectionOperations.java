package io.github.rivomesh.platform;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.SavedConnectionCommand;

import java.util.Map;
import java.util.ServiceLoader;
import java.util.stream.Collectors;

/** Installs saved-connection commands contributed by connector providers. */
final class SavedConnectionOperations {
    private static final Map<String, SavedConnectionCommand.Operation> OPERATIONS = ServiceLoader.load(SavedConnectionCommand.class).stream()
            .map(ServiceLoader.Provider::get)
            .peek(provider -> ConnectorProtocol.SPI.requireSupported(provider.spiVersion()))
            .flatMap(provider -> provider.operations().stream())
            .collect(Collectors.toUnmodifiableMap(SavedConnectionCommand.Operation::name, java.util.function.Function.identity()));

    private SavedConnectionOperations() {}

    static SavedConnectionCommand.Handler find(String operation) {
        var command = OPERATIONS.get(operation);
        return command == null ? null : command.handler();
    }

    static boolean tenantWizard(String operation) {
        var command = OPERATIONS.get(operation);
        return command != null && command.tenantWizard();
    }
}
