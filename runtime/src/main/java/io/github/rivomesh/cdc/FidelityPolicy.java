package io.github.rivomesh.cdc;

import io.github.rivomesh.api.FidelityProvider.Check;
import io.github.rivomesh.api.FidelityProvider.Claim;
import io.github.rivomesh.api.FidelityProvider.Grade;

import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Pure evaluation of one plan. Provider verification and operator approval cannot raise a grade. */
public final class FidelityPolicy {
    private FidelityPolicy() {}

    /** Inapplicability belongs to the plan, never to an absent or declining provider. */
    public record Requirement(Check check, String exclusion) {
        public Requirement {
            Objects.requireNonNull(check);
            if (exclusion != null && exclusion.isBlank()) throw new IllegalArgumentException("FIDELITY_MISSING_REASON");
        }
        public boolean required() { return exclusion == null; }
    }

    public record Decision(Check check, Claim result) {}

    public record Assessment(List<Decision> decisions) {
        public Assessment { decisions = List.copyOf(decisions); }

        public boolean exact() { return accepts(false); }
        public boolean lossless() { return accepts(true); }

        private boolean accepts(boolean reversible) {
            boolean applicable = false;
            for (var decision : decisions) {
                var grade = decision.result().grade();
                if (grade == Grade.NOT_APPLICABLE) continue;
                if (grade != Grade.EXACT && !(reversible && grade == Grade.LOSSLESS)) return false;
                applicable = true;
            }
            return applicable;
        }
    }

    public static Assessment evaluate(List<Requirement> requirements, Map<Check, Claim> claims) {
        if (requirements.stream().map(Requirement::check).distinct().count() != requirements.size())
            throw new IllegalArgumentException("FIDELITY_DUPLICATE_CHECK");
        return new Assessment(requirements.stream().map(item -> {
            var check = item.check();
            if (!item.required()) return new Decision(check,
                    new Claim(Grade.NOT_APPLICABLE, item.exclusion(), "", List.of()));
            var claim = claims.get(check);
            if (claim == null || claim.grade() == Grade.NOT_APPLICABLE)
                claim = new Claim(Grade.UNKNOWN, "FIDELITY_MISSING_CLAIM", "PROVIDE_STAGE_EVIDENCE", List.of());
            return new Decision(check, claim);
        }).toList());
    }
}
