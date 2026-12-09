package io.github.rivomesh.api;

import io.github.rivomesh.api.JdbcTargetProvider.CapturePairing;

import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

/** Allows a source connector to supply pairings and console fields from its older target profiles. */
public interface JdbcCaptureCompatibility {
    default int spiVersion() { return ConnectorProtocol.SPI.version(); }

    Set<CapturePairing> pairings(JdbcTargetProvider target, JdbcTargetProvider.Wizard legacyWizard);

    default Map<String, Object> targetView(JdbcTargetProvider target, JdbcTargetProvider.Wizard legacyWizard,
                                           Predicate<CapturePairing> supported, boolean schemaReplay) {
        return Map.of();
    }

    default Map<String, Object> wizardView(JdbcTargetProvider.Wizard wizard) {
        return Map.of();
    }
}
