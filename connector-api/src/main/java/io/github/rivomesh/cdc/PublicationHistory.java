package io.github.rivomesh.cdc;

import java.util.function.BiPredicate;
import java.util.function.UnaryOperator;

/** Signed origin and readiness operations for an existing publication ledger. */
public interface PublicationHistory {
    enum Phase { PENDING, READY }

    record Origin(String authority, String task, String directory, String initialConfiguration,
                  String generation, String signature) {}

    record Enrollment(Origin origin, String phaseSignature) {}

    String controlKey(String taskHash);

    Enrollment enroll(String authority, String task, String directory, String version, UnaryOperator<String> sign);

    String signPhase(Origin origin, Phase phase, UnaryOperator<String> sign);

    boolean matchesPhase(Origin origin, Phase phase, String signature, BiPredicate<String, String> verify);

    boolean verifies(Origin origin, BiPredicate<String, String> verify);

    String fixedProof(Origin origin, Object controlTopic, UnaryOperator<String> sign);
}
