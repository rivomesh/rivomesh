package io.github.rivomesh.cdc;

import java.util.List;
import java.util.UUID;
import java.util.function.BiPredicate;
import java.util.function.UnaryOperator;

/** The deployed V1 history and Worker-grant signature domains. */
final class KafkaPublicationHistory implements PublicationHistory {
    @Override public String controlKey(String taskHash) {
        return PublicationHistoryEnrollment.controlKey(taskHash);
    }

    @Override public Enrollment enroll(String authority, String task, String directory, String version,
                                       UnaryOperator<String> sign) {
        String generation = UUID.randomUUID().toString();
        String signature = sign.apply(KafkaHistoryOrigin.signatureDomain(authority, task, directory, version, generation));
        var origin = new Origin(authority, task, directory, version, generation, signature);
        return new Enrollment(origin, signPhase(origin, Phase.PENDING, sign));
    }

    @Override public String signPhase(Origin origin, Phase phase, UnaryOperator<String> sign) {
        return sign.apply(domain(nativeOrigin(origin), phase));
    }

    @Override public boolean matchesPhase(Origin origin, Phase phase, String signature,
                                          BiPredicate<String, String> verify) {
        return verify.test(domain(nativeOrigin(origin), phase), signature);
    }

    @Override public boolean verifies(Origin origin, BiPredicate<String, String> verify) {
        var value = nativeOrigin(origin);
        return verify.test(value.signatureDomain(), value.signature());
    }

    @Override public String fixedProof(Origin origin, Object controlTopic, UnaryOperator<String> sign) {
        return Codec.sha256(sign.apply("ratis-kafka-notice-history-v1\n"
                + Codec.encode(List.of(nativeOrigin(origin), controlTopic))));
    }

    KafkaPhysicalReceipt.Grant grant(KafkaPhysicalReceipt.Scope scope, KafkaPhysicalReceipt.MemberWitness member,
                                     Origin origin, UnaryOperator<String> sign) {
        String key = sign.apply(scope.keyDomain());
        if (origin == null) return new KafkaPhysicalReceipt.Grant(scope, key, member);
        var nativeOrigin = nativeOrigin(origin);
        return new KafkaPhysicalReceipt.Grant(scope, key, member, nativeOrigin, sign.apply(nativeOrigin.intentKeyDomain()));
    }

    private static String domain(KafkaHistoryOrigin origin, Phase phase) {
        return phase == Phase.READY ? origin.readyDomain() : origin.pendingDomain();
    }

    private static KafkaHistoryOrigin nativeOrigin(Origin origin) {
        return new KafkaHistoryOrigin(origin.authority(), origin.task(), origin.directory(), origin.initialConfiguration(),
                origin.generation(), origin.signature());
    }
}
