package io.github.rivomesh.cdc;

import io.github.rivomesh.api.FidelityProvider.*;
import io.github.rivomesh.cdc.FidelityPolicy.Requirement;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static io.github.rivomesh.cdc.FidelityPolicy.evaluate;
import static org.junit.jupiter.api.Assertions.*;

class FidelityPolicyTest {
    private final Check value = new Check("a", "order.total", "snapshot", "value");
    private final Check type = new Check("a", "order.total", "snapshot", "nativeType");
    private final Check log = new Check("a", "order.total", "decode", "nativeType");
    private final Claim exact = new Claim(Grade.EXACT, "EQUAL", "", List.of());
    private final List<Requirement> required = List.of(new Requirement(value, null), new Requirement(type, null));

    @Test void equalValueAndVerifiedLossCannotMaskTypeChange() {
        var loss = new Claim(Grade.LOSSY, "VERIFIED_ROUNDING", "WIDEN", List.of());
        var result = evaluate(required, Map.of(value, exact, type, loss));
        assertFalse(result.lossless());
        assertEquals(type, result.decisions().get(1).check());
        assertEquals(loss, result.decisions().get(1).result());
        var reversible = new Claim(Grade.LOSSLESS, "INVERTIBLE", "", List.of());
        var converted = evaluate(required, Map.of(value, exact, type, reversible));
        assertTrue(converted.lossless());
        assertFalse(converted.exact());
    }

    @Test void requiredStageNeedsItsOwnProof() {
        var checks = List.of(new Requirement(type, null), new Requirement(log, null));
        var missing = evaluate(checks, Map.of(type, exact));
        assertEquals(Grade.UNKNOWN, missing.decisions().get(1).result().grade());
        assertFalse(missing.exact());
        var pending = new Claim(Grade.CONDITIONAL, "UNPROVEN", "CHECK", List.of("encoding"));
        assertFalse(evaluate(checks, Map.of(type, exact, log, pending)).lossless());
        assertTrue(evaluate(checks, Map.of(type, exact, log, exact)).exact());
        var skip = new Claim(Grade.NOT_APPLICABLE, "NO_LOG", "", List.of());
        assertFalse(evaluate(checks, Map.of(type, exact, log, skip)).exact());
        assertThrows(IllegalArgumentException.class, () -> evaluate(List.of(checks.getFirst(), checks.getFirst()), Map.of()));
    }

    @Test void emptyOrExcludedPlanIsNotExact() {
        assertFalse(evaluate(List.of(), Map.of()).lossless());
        var result = evaluate(List.of(new Requirement(log, "SNAPSHOT_ONLY")), Map.of());
        assertFalse(result.exact());
        assertEquals(Grade.NOT_APPLICABLE, result.decisions().getFirst().result().grade());
        assertThrows(IllegalArgumentException.class, () -> new Requirement(log, ""));
    }
}
