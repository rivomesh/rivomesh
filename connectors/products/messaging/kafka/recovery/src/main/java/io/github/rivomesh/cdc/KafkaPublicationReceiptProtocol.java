package io.github.rivomesh.cdc;

import io.github.rivomesh.SyncFailure;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Set;
import java.util.function.UnaryOperator;

public final class KafkaPublicationReceiptProtocol implements PublicationReceiptProtocol {
    private final MessageNoticeRecovery notices = new KafkaNoticeRecovery();
    private final KafkaPublicationHistory history = new KafkaPublicationHistory();
    private final PublicationReceiptReview reviews = new KafkaPublicationEvidenceReview();

    @Override public MessageNoticeRecovery notices() { return notices; }

    @Override public PublicationHistory history() { return history; }

    @Override public PublicationReceiptReview reviews() { return reviews; }

    @Override public String workerGrantVariable() { return KafkaPhysicalReceipt.GRANT_ENV; }

    @Override public String encodeGrant(PublicationOwnership.Grant grant) {
        return KafkaPublicationWire.grant(grant).encode();
    }

    @Override public PublicationOwnership.Grant decodeGrant(String encoded, String task, byte[] workerProjection)
            throws Exception {
        return KafkaPublicationWire.wrap(KafkaPhysicalReceipt.Grant.open(encoded, task, workerProjection));
    }

    @Override public String scopeDomain(PublicationOwnership.Scope scope) {
        return KafkaPublicationWire.scope(scope).keyDomain();
    }

    @Override public String memberDomain(PublicationOwnership.Member member) {
        return KafkaPublicationWire.member(member).signatureDomain();
    }

    @Override public PublicationOwnership.Grant issueGrant(PublicationOwnership.Member member,
            PublicationHistory.Origin origin, UnaryOperator<String> sign) {
        var nativeMember = KafkaPublicationWire.member(member);
        var witness = new KafkaPhysicalReceipt.MemberWitness(nativeMember, sign.apply(nativeMember.signatureDomain()));
        return KafkaPublicationWire.wrap(history.grant(nativeMember.scope(), witness, origin, sign));
    }

    @Override public void validateTopic(PublicationOwnership.Topic topic) {
        KafkaPublicationWire.topic(topic);
    }

    @Override public void validateStore(String pipelineId, ReceiptStore store, PublicationOwnership.Grant grant) {
        if (grant != null && (store == null || !pipelineId.equals(grant.scope().task())))
            throw new IllegalArgumentException("KAFKA_PHYSICAL_STORE_REQUIRED");
        if (grant == null && store != null && store.fixedPublicationRoute())
            throw new IllegalArgumentException("KAFKA_PHYSICAL_ROUTE_ORIGIN_REQUIRED");
    }

    @Override public Observer observe(String target, String generation, ReceiptStore store, PublicationOwnership.Grant grant) {
        return new MessagePublicationEvidence(target, generation, store, grant);
    }

    @Override public void prepare(PublicationEvidenceJournal journal, Connection connection, boolean mayCreate) throws Exception {
        JdbcPublicationEvidence.prepare(journal, connection, mayCreate);
    }

    @Override public SyncFailure notReady(SQLException failure) {
        return JdbcPublicationEvidence.notReady(failure);
    }

    @Override public void stage(PublicationEvidenceJournal journal, Connection connection, String target, String generation,
                                long epoch, long sequence, String hash, PublicationOwnership.Signed proof) throws Exception {
        JdbcPublicationEvidence.stage(journal, connection, target, generation, epoch, sequence, hash, KafkaPublicationWire.proof(proof));
    }

    @Override public void acknowledge(PublicationEvidenceJournal journal, Connection connection, String target,
                                      String generation, long epoch, long sequence) throws Exception {
        JdbcPublicationEvidence.acknowledge(journal, connection, target, generation, epoch, sequence);
    }

    @Override public PublicationOwnership.Signed verified(PublicationEvidenceJournal journal, Connection connection,
            String target, String generation, PublicationOwnership.Grant grant) throws Exception {
        return JdbcPublicationEvidence.verified(journal, connection, target, generation, KafkaPublicationWire.grant(grant));
    }

    @Override public PublicationOwnership.Signed attested(PublicationEvidenceJournal journal, Connection connection,
            String target, String generation, String version) throws Exception {
        return JdbcPublicationEvidence.attested(journal, connection, target, generation, version);
    }

    @Override public void validateHistoryGrant(boolean historyRequired, PublicationOwnership.Grant grant) {
        if (historyRequired != (grant != null && grant.historyOrigin() != null))
            throw new IllegalStateException("KAFKA_HISTORY_ORIGIN_MANAGED_GRANT_REQUIRED");
    }

    @Override public void prepareHistory(PublicationEvidenceJournal journal, Connection connection) throws Exception {
        JdbcPublicationHistoryOrigin.prepare(journal, connection);
    }

    @Override public void insertHistory(PublicationEvidenceJournal journal, Connection connection, Set<String> targets)
            throws Exception {
        JdbcPublicationHistoryOrigin.insert(journal, connection, KafkaPublicationWire.grant(journal.grant()), targets);
    }

    @Override public void verifyHistory(PublicationEvidenceJournal journal, Connection connection, String generation)
            throws Exception {
        JdbcPublicationHistoryOrigin.requireTables(journal, connection);
        JdbcPublicationHistoryOrigin.verify(journal, connection, KafkaPublicationWire.grant(journal.grant()).historyOrigin(), generation);
    }

    @Override public void beforeSend(PublicationEvidenceJournal journal, Connection connection, String target, String generation,
                                     long epoch, List<ConfirmedPublisher.Message> messages) throws Exception {
        JdbcPublicationHistoryOrigin.beforeSend(journal, connection, target, generation, epoch, messages);
    }

    @Override public IllegalStateException historyUnavailable() {
        return JdbcPublicationHistoryOrigin.refused();
    }
}
