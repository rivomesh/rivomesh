package io.github.rivomesh.cdc;

import java.util.List;
import java.util.UUID;
import java.util.function.BiPredicate;
import java.util.function.UnaryOperator;

/** Persisted V1 origin and signed enrollment phase for the first-send receipt ledger. */
public record PublicationHistoryEnrollment(KafkaHistoryOrigin origin, String phaseSignature) {
    public static String controlKey(String taskHash) {
        return "kafka/history/" + taskHash;
    }

    public static PublicationHistoryEnrollment pending(KafkaPhysicalReceipt.Scope scope, String version,
                                                        UnaryOperator<String> sign) {
        String generation = UUID.randomUUID().toString();
        String signature = sign.apply(KafkaHistoryOrigin.signatureDomain(scope.authorityId(), scope.task(),
                scope.ownerDirectory(), version, generation));
        var origin = new KafkaHistoryOrigin(scope.authorityId(), scope.task(), scope.ownerDirectory(),
                version, generation, signature);
        return new PublicationHistoryEnrollment(origin, sign.apply(origin.pendingDomain()));
    }

    public boolean belongsTo(KafkaPhysicalReceipt.Scope scope, BiPredicate<String, String> verify) {
        return origin != null && scope.authorityId().equals(origin.authority()) && scope.task().equals(origin.task())
                && scope.ownerDirectory().equals(origin.directory()) && verify.test(origin.signatureDomain(), origin.signature())
                && (verify.test(origin.pendingDomain(), phaseSignature) || verify.test(origin.readyDomain(), phaseSignature));
    }

    public PublicationHistoryEnrollment markReady(UnaryOperator<String> sign) {
        return new PublicationHistoryEnrollment(origin, sign.apply(origin.readyDomain()));
    }

    public boolean readyFor(String generation, BiPredicate<String, String> verify) {
        return verify.test(origin.readyDomain(), phaseSignature) && origin.generation().equals(generation);
    }

    public String fixedProof(Object controlTopic, UnaryOperator<String> sign) {
        return Codec.sha256(sign.apply("ratis-kafka-notice-history-v1\n" + Codec.encode(List.of(origin, controlTopic))));
    }
}
