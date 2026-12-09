package io.github.rivomesh.api;

import java.util.List;

/** Bounded native receipt reads, with the durable review cut furnished by the host. */
public interface MessagePublicationReview {
    record Cut(String generation, long acknowledged, String transactionId, String transactionHash, String clusterHash) {}
    record Receipt(String namespace, String offset, String payloadSha256) {}
    record Proof(String topicIdentitySha256, List<Receipt> receipts) {
        public Proof { receipts = List.copyOf(receipts); }
    }
    record Destination(String brokerIdentity, String resourceId) {}

    Proof reviewPublication(ConnectorProvider.Settings target, String pipeline, Cut cut) throws Exception;

    Destination matchingDestination(ConnectorProvider.Settings target, String identity) throws Exception;

    String inspectDestinationIdentity(ConnectorProvider.Settings target, long deadlineNanos) throws Exception;
}
