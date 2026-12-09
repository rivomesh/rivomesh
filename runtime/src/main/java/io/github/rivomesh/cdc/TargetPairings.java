package io.github.rivomesh.cdc;

import io.github.rivomesh.api.TaskScope;

import java.util.Map;

/** Stable catalog projection of the same target pairing used by task admission. */
final class TargetPairings {
    private TargetPairings() {}

    static void describe(Map<String, Object> catalog, TaskScope.Pairing pairing) {
        if (pairing == null) return;
        catalog.put("taskPairing", Map.of(
                "sourceProducts", pairing.sourceProducts().stream().sorted().toList(),
                "modes", pairing.modes().stream().map(Enum::name).sorted().toList(),
                "externalJournalProducts", pairing.externalJournalProducts().stream().sorted().toList()));
    }
}
