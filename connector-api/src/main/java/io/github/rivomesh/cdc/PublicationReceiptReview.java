package io.github.rivomesh.cdc;

import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

/** Read-only broker review against an independently fenced host journal snapshot. */
public interface PublicationReceiptReview {
    record Receipt(String namespace, String offset, String payloadSha256) {}

    record Predecessor(String ownerNode, String target, String acknowledgedSequence, List<Receipt> receipts) {
        public Predecessor { receipts = List.copyOf(receipts); }
    }

    record Snapshot<W>(W fence, String generation, long epoch, long acknowledgedSequence, String transactionSha256,
                       String clusterSha256, PublicationOwnership.Signed proof) {}

    @FunctionalInterface
    interface Read<T> { T read() throws Exception; }

    <W> Map<String, Object> inspect(PublicationOwnership.Scope scope, Predecessor predecessor, String key,
            Predicate<PublicationOwnership.MemberWitness> verifyMember, Read<Snapshot<W>> snapshots,
            Read<PublicationOwnership.Topic> topics) throws Exception;
}
