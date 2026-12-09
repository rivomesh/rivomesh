package io.github.rivomesh.cdc;

import java.util.Set;
import java.util.concurrent.TimeUnit;

/** V1 physical publication evidence and its atomic journal receipt. */
final class MessagePublicationEvidence implements PublicationReceiptProtocol.Observer {
    private final String target,generation;
    private final PublicationReceiptProtocol.ReceiptStore journal;
    private final PublicationOwnership.Grant grant;
    private final boolean fixed;
    private boolean recorded;
    private long lastAttempt;

    MessagePublicationEvidence(String target, String generation, PublicationReceiptProtocol.ReceiptStore journal,
                               PublicationOwnership.Grant grant) {
        this.target = target;
        this.generation = generation;
        this.journal = journal;
        this.grant = grant;
        this.fixed = journal.fixedPublicationRoute();
    }

    @Override public PublicationReceiptProtocol.Committer observe(Set<String> namespaces,
            PublicationReceiptProtocol.Publisher publisher) throws Exception {
        if(namespaces.size()>KafkaPhysicalReceipt.MAX_WIRE)return this::commit;
        long now=System.nanoTime();
        if(!fixed){
            if(recorded||lastAttempt!=0&&now-lastAttempt<TimeUnit.SECONDS.toNanos(30))return this::commit;
            if(journal.publicationReceipt(generation,grant)!=null){
                recorded=true;
                return this::commit;
            }
        }
        if(!(publisher.open() instanceof KafkaPhysicalPublisher transport))
            throw new IllegalStateException("KAFKA_PHYSICAL_PUBLISHER_REQUIRED");
        lastAttempt=now;
        transport.beginPhysicalObservation(namespaces);
        return (epoch,sequence,transactionId,hash)->{
            var proof=transport.finishPhysicalObservation();
            if(proof==null)commit(epoch,sequence,transactionId,hash);
            else journal.committed(epoch,sequence,transactionId,hash,KafkaPublicationWire.grant(grant).sign(target,generation,epoch,sequence,hash,proof));
        };
    }

    private void commit(long epoch, long sequence, String transactionId, String hash) throws Exception {
        journal.committed(epoch, sequence, transactionId, hash, null);
    }
}
