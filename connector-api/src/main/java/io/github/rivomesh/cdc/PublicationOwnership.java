package io.github.rivomesh.cdc;

import io.github.rivomesh.recovery.FailureEvidence;

/** Host-visible identity for a fenced publication. The provider supplies the grant and proof codecs. */
public final class PublicationOwnership {
    private PublicationOwnership() {}

    public record Scope(String authorityId, String task, String ownerDirectory, String configurationVersion,
                        String workerProjectionSha256) {}

    public record Member(Scope scope, String node, String incarnation, long epoch,
                         long observedUtcMillis, long expiresUtcMillis) {}

    public record MemberWitness(Member member, String signature) {}

    public record Topic(String clusterSha256, String topicId) {
        public Topic {
            if (!FailureEvidence.hash(clusterSha256) || topicId == null || topicId.isBlank() || topicId.length() > 256)
                throw new IllegalArgumentException("PUBLICATION_TOPIC_INVALID");
        }
    }

    public interface Grant {
        Scope scope();
        MemberWitness member();
        PublicationHistory.Origin historyOrigin();
    }

    /** Provider-owned attestation passed through the host's fenced journal callbacks. */
    public interface Signed {}
}
