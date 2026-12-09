package io.github.rivomesh.cdc;

import java.time.Instant;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Predicate;

/** Checks the signed physical receipt against a host-supplied, independently fenced predecessor. */
final class KafkaPublicationEvidenceReview implements PublicationReceiptReview {
    @Override public <W> Map<String, Object> inspect(PublicationOwnership.Scope scope, Predecessor predecessor, String key,
            Predicate<PublicationOwnership.MemberWitness> verifyMember, Read<Snapshot<W>> snapshots,
            Read<PublicationOwnership.Topic> topics) throws Exception {
        var first = snapshots.read();
        if (!verified(first, scope, predecessor, key, verifyMember))
            return result("MISSING", "KAFKA_PHYSICAL_RECEIPT_UNVERIFIED", scope, predecessor);
        PublicationOwnership.Topic topic;
        try {
            topic = topics.read();
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
            throw stopped;
        } catch (Exception unavailable) {
            return result("UNREACHABLE", "KAFKA_PHYSICAL_RECEIPT_BROKER_UNAVAILABLE", scope, predecessor);
        }
        if (!first.equals(snapshots.read()))
            throw new IllegalStateException("KAFKA_PHYSICAL_RECEIPT_FAILURE_CHANGED");
        var receipt = KafkaPublicationWire.proof(first.proof()).receipt();
        if (!receipt.observation().topic().equals(KafkaPublicationWire.topic(topic)))
            return result("MISSING", "KAFKA_PHYSICAL_RECEIPT_TOPIC_CHANGED", scope, predecessor);
        var response = result("VERIFIED", "KAFKA_PHYSICAL_RECEIPT_VERIFIED", scope, predecessor);
        response.put("receiptSha256", Codec.sha256(Codec.encode(first.proof())));
        response.put("publishedAt", Instant.ofEpochMilli(receipt.journalTime().publishedUtcMillis()).toString());
        response.put("acknowledgedAt", Instant.ofEpochMilli(receipt.journalTime().acknowledgedUtcMillis()).toString());
        return response;
    }

    private static boolean verified(Snapshot<?> candidate, PublicationOwnership.Scope scope, Predecessor predecessor,
            String key, Predicate<PublicationOwnership.MemberWitness> verifyMember) {
        var proof = KafkaPublicationWire.proof(candidate.proof());
        if (proof == null) return false;
        var receipt = proof.receipt();
        var time = receipt.journalTime();
        var member = receipt.member();
        if (member == null || time == null || time.acknowledgementEpoch() == null
                || time.acknowledgementEpoch() > candidate.epoch() || !KafkaPublicationWire.scope(scope).equals(receipt.scope())
                || !predecessor.ownerNode().equals(member.member().node()) || !predecessor.target().equals(receipt.target())
                || !candidate.generation().equals(receipt.generation())
                || receipt.sequence() != candidate.acknowledgedSequence()
                || !candidate.transactionSha256().equals(receipt.transactionSha256())
                || !candidate.clusterSha256().equals(receipt.observation().topic().clusterSha256())
                || !new KafkaPhysicalReceipt.Grant(receipt.scope(), key, member).verifies(proof)
                || !verifyMember.test(KafkaPublicationWire.witness(member)))
            return false;
        var wires = receipt.observation().commits().stream().map(wire -> new Receipt(
                wire.namespace(), Long.toString(wire.offset()), wire.payloadSha256())).toList();
        return new HashSet<>(wires).equals(new HashSet<>(predecessor.receipts()));
    }

    private static Map<String, Object> result(String status, String code, PublicationOwnership.Scope scope, Predecessor predecessor) {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("status", status);
        result.put("code", code);
        result.put("configurationVersion", scope.configurationVersion());
        result.put("targetId", predecessor.target());
        result.put("acknowledgedSequence", predecessor.acknowledgedSequence());
        return result;
    }
}
