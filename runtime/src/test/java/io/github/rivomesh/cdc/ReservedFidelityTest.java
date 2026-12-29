package io.github.rivomesh.cdc;

import io.github.rivomesh.api.FidelityProvider;
import io.github.rivomesh.api.FidelityProvider.*;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

/** Test-only extension. No service registration, product IDs or catalog entries. */
class ReservedFidelityTest {
    private record Fixture(String shape, Map<String, String> parameters) implements FidelityProvider {
        @Override public Optional<Description> describe(Scope scope) {
            return Optional.of(new Description(1, scope,
                    new Descriptor(shape, "sample", shape, "record", parameters, List.of(), "utf8")));
        }

        @Override public Optional<Claim> compare(Check check, Description source, Description target) {
            var dimension = check.dimension();
            String expected = source.root().parameters().get(dimension);
            if (expected == null) return Optional.empty();
            if (expected.equals(target.root().parameters().get(dimension)))
                return Optional.of(new Claim(Grade.EXACT, "PRESERVED", "", List.of()));
            return Optional.of(new Claim(Grade.UNSUPPORTED, "INCOMPATIBLE_" + dimension, "KEEP_ORIGINAL", List.of()));
        }
    }

    private void verify(String shape, String dimension, Map<String, String> original, String changed) {
        var source = new Scope("fixture", "1", "sample", "single", "src", "1");
        var target = new Scope("fixture", "1", "sample", "single", "dst", "1");
        var fixture = new Fixture(shape, original);
        var input = FidelityProvider.lookup(fixture, source).orElseThrow();
        var check = new Check("fixture", "sample", "apply", dimension);
        for (boolean compatible : List.of(true, false)) {
            var copy = new java.util.HashMap<>(original);
            if (!compatible) copy.put(dimension, changed);
            var destination = new Fixture(shape, copy);
            var output = FidelityProvider.lookup(destination, target).orElseThrow();
            var claim = destination.compare(check, input, output).orElseThrow();
            var result = FidelityPolicy.evaluate(List.of(new FidelityPolicy.Requirement(check, null)),
                    Map.of(check, claim));
            assertEquals(compatible, result.exact());
            if (!compatible) assertEquals("INCOMPATIBLE_" + dimension, result.decisions().getFirst().result().reason());
        }
    }

    @Test void nanosecondPointsCollideAtMillisecondResolution() {
        assertEquals(1_000_001L / 1_000_000, 1_000_002L / 1_000_000);
        verify("point", "resolution", Map.of("resolution", "ns", "points", "1000001,1000002"), "ms");
    }

    @Test void retryAfterCommitRequiresIdempotency() {
        verify("api", "retry", Map.of("cursor", "42", "retry", "idempotency-key"), "unkeyed");
    }

    @Test void hiddenFieldIsNotADeletion() {
        verify("saas", "hidden", Map.of("externalId", "abc", "hidden", "absent"), "delete");
    }

    @Test void qualityAndUnitAreTelemetryOnly() {
        verify("telemetry", "replay", Map.of("quality", "uncertain", "unit", "mV", "replay", "observe"), "actuate");
    }

    @Test void cumulativeCounterResetIsNotANegativeDelta() {
        verify("counter", "decrease", Map.of("values", "91,0", "decrease", "reset"), "negative-delta");
    }
}
