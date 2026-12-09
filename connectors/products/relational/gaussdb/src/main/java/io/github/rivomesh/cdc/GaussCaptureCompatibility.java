package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JdbcCaptureCompatibility;
import io.github.rivomesh.api.JdbcTargetProvider;
import io.github.rivomesh.api.JdbcTargetProvider.CapturePairing;
import io.github.rivomesh.api.JdbcTargetProvider.GaussCapture;

import java.util.EnumSet;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;

public final class GaussCaptureCompatibility implements JdbcCaptureCompatibility {
    private static Set<GaussCapture> profiles(JdbcTargetProvider target, JdbcTargetProvider.Wizard legacyWizard) {
        var declared = target.gaussCaptureProfiles();
        if (declared != null) return Set.copyOf(declared);
        return legacyWizard != null && legacyWizard.gaussCapture() ? EnumSet.allOf(GaussCapture.class) : Set.of();
    }

    @Override public Set<CapturePairing> pairings(JdbcTargetProvider target, JdbcTargetProvider.Wizard legacyWizard) {
        return profiles(target, legacyWizard).stream().map(GaussCapture::pairing).collect(Collectors.toUnmodifiableSet());
    }

    @Override public Map<String, Object> targetView(JdbcTargetProvider target, JdbcTargetProvider.Wizard legacyWizard,
                                                     Predicate<CapturePairing> supported, boolean schemaReplay) {
        var pairings = profiles(target, legacyWizard).stream().filter(mode -> supported.test(mode.pairing())).sorted().toList();
        return Map.of("gaussCaptureProfiles", pairings.stream().map(Enum::name).toList(),
                "gaussDdlProfiles", schemaReplay
                        ? pairings.stream().filter(mode -> mode != GaussCapture.CENTRALIZED_B).map(Enum::name).toList()
                        : java.util.List.of());
    }

    @Override public Map<String, Object> wizardView(JdbcTargetProvider.Wizard wizard) {
        return Map.of("gaussCapture", wizard.gaussCapture());
    }
}
