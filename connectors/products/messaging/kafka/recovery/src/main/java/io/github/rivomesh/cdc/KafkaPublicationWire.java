package io.github.rivomesh.cdc;

/** Adapts the published Kafka V1 envelopes without changing the serialized or signed values. */
final class KafkaPublicationWire {
    private KafkaPublicationWire() {}

    static KafkaPhysicalReceipt.Scope scope(PublicationOwnership.Scope scope) {
        return new KafkaPhysicalReceipt.Scope(scope.authorityId(), scope.task(), scope.ownerDirectory(),
                scope.configurationVersion(), scope.workerProjectionSha256());
    }

    static KafkaPhysicalReceipt.Member member(PublicationOwnership.Member member) {
        return new KafkaPhysicalReceipt.Member(scope(member.scope()), member.node(), member.incarnation(), member.epoch(),
                member.observedUtcMillis(), member.expiresUtcMillis());
    }

    static PublicationOwnership.MemberWitness witness(KafkaPhysicalReceipt.MemberWitness witness) {
        var member = witness.member();
        return new PublicationOwnership.MemberWitness(new PublicationOwnership.Member(scope(member.scope()),
                member.node(), member.incarnation(), member.epoch(), member.observedUtcMillis(),
                member.expiresUtcMillis()), witness.signature());
    }

    static KafkaPhysicalReceipt.Topic topic(PublicationOwnership.Topic topic) {
        return topic == null ? null : new KafkaPhysicalReceipt.Topic(topic.clusterSha256(), topic.topicId());
    }

    static KafkaPhysicalReceipt.Signed proof(PublicationOwnership.Signed proof) {
        if (proof == null || proof instanceof KafkaPhysicalReceipt.Signed) return (KafkaPhysicalReceipt.Signed) proof;
        throw incompatibleEvidence();
    }

    static KafkaPhysicalReceipt.Grant grant(PublicationOwnership.Grant grant) {
        if (grant == null) return null;
        if (grant instanceof Grant adapter) return adapter.nativeGrant();
        throw incompatibleEvidence();
    }

    static PublicationOwnership.Grant wrap(KafkaPhysicalReceipt.Grant grant) {
        return grant == null ? null : new Grant(grant);
    }

    private static PublicationOwnership.Scope scope(KafkaPhysicalReceipt.Scope scope) {
        return new PublicationOwnership.Scope(scope.authorityId(), scope.task(), scope.ownerDirectory(),
                scope.configurationVersion(), scope.workerProjectionSha256());
    }

    private static IllegalArgumentException incompatibleEvidence() {
        return new IllegalArgumentException("KAFKA_PHYSICAL_RECEIPT_INVALID");
    }

    private record Grant(KafkaPhysicalReceipt.Grant nativeGrant) implements PublicationOwnership.Grant {
        @Override public PublicationOwnership.Scope scope() {
            return KafkaPublicationWire.scope(nativeGrant.scope());
        }

        @Override public PublicationOwnership.MemberWitness member() {
            return nativeGrant.member() == null ? null : KafkaPublicationWire.witness(nativeGrant.member());
        }

        @Override public PublicationHistory.Origin historyOrigin() {
            var origin = nativeGrant.historyOrigin();
            return origin == null ? null : new PublicationHistory.Origin(origin.authority(), origin.task(),
                    origin.directory(), origin.initialConfiguration(), origin.generation(), origin.signature());
        }
    }
}
