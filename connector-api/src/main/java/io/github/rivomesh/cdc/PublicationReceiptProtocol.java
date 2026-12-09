package io.github.rivomesh.cdc;

import io.github.rivomesh.SyncFailure;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.function.UnaryOperator;

/** Product-owned physical receipt behavior invoked at the host's fenced publication boundaries. */
public interface PublicationReceiptProtocol {
    interface ReceiptStore {
        boolean fixedPublicationRoute();
        PublicationOwnership.Signed publicationReceipt(String generation, PublicationOwnership.Grant grant) throws Exception;
        void committed(long epoch, long sequence, String transactionId, String hash, PublicationOwnership.Signed proof) throws Exception;
    }

    @FunctionalInterface
    interface Publisher { ConfirmedPublisher open() throws Exception; }

    @FunctionalInterface
    interface Committer { void commit(long epoch, long sequence, String transactionId, String hash) throws Exception; }

    @FunctionalInterface
    interface Observer { Committer observe(Set<String> namespaces, Publisher publisher) throws Exception; }

    String workerGrantVariable();
    String encodeGrant(PublicationOwnership.Grant grant);
    PublicationOwnership.Grant decodeGrant(String encoded, String task, byte[] workerProjection) throws Exception;

    String scopeDomain(PublicationOwnership.Scope scope);
    String memberDomain(PublicationOwnership.Member member);

    PublicationOwnership.Grant issueGrant(PublicationOwnership.Member member, PublicationHistory.Origin origin,
                                          UnaryOperator<String> sign);

    void validateTopic(PublicationOwnership.Topic topic);

    PublicationReceiptReview reviews();

    default MessageNoticeRecovery notices() {
        throw new IllegalStateException("PUBLICATION_NOTICE_PROVIDER_NOT_INSTALLED");
    }

    default PublicationHistory history() {
        throw new IllegalStateException("PUBLICATION_HISTORY_PROVIDER_NOT_INSTALLED");
    }

    void validateStore(String pipelineId, ReceiptStore store, PublicationOwnership.Grant grant);

    Observer observe(String target, String generation, ReceiptStore store, PublicationOwnership.Grant grant);

    void prepare(PublicationEvidenceJournal journal, Connection connection, boolean mayCreate) throws Exception;
    SyncFailure notReady(SQLException failure);
    void stage(PublicationEvidenceJournal journal, Connection connection, String target, String generation,
               long epoch, long sequence, String hash, PublicationOwnership.Signed proof) throws Exception;
    void acknowledge(PublicationEvidenceJournal journal, Connection connection, String target, String generation,
                     long epoch, long sequence) throws Exception;
    PublicationOwnership.Signed verified(PublicationEvidenceJournal journal, Connection connection, String target,
                                         String generation, PublicationOwnership.Grant grant) throws Exception;
    PublicationOwnership.Signed attested(PublicationEvidenceJournal journal, Connection connection, String target,
                                         String generation, String version) throws Exception;

    void validateHistoryGrant(boolean historyRequired, PublicationOwnership.Grant grant);
    void prepareHistory(PublicationEvidenceJournal journal, Connection connection) throws Exception;
    void insertHistory(PublicationEvidenceJournal journal, Connection connection, Set<String> targets) throws Exception;
    void verifyHistory(PublicationEvidenceJournal journal, Connection connection, String generation) throws Exception;
    void beforeSend(PublicationEvidenceJournal journal, Connection connection, String target, String generation,
                    long epoch, List<ConfirmedPublisher.Message> messages) throws Exception;
    IllegalStateException historyUnavailable();

    static PublicationReceiptProtocol installed() { return Installed.PROTOCOL; }

    static PublicationReceiptProtocol require() {
        var provider = installed();
        if (provider == null) throw new IllegalStateException("PUBLICATION_RECEIPT_PROVIDER_NOT_INSTALLED");
        return provider;
    }

    final class Installed {
        private static final PublicationReceiptProtocol PROTOCOL = load();

        private Installed() {}

        private static PublicationReceiptProtocol load() {
            var providers = ServiceLoader.load(PublicationReceiptProtocol.class).iterator();
            if (!providers.hasNext()) return null;
            var protocol = providers.next();
            if (providers.hasNext()) throw new IllegalStateException("PUBLICATION_RECEIPT_PROVIDER_AMBIGUOUS");
            return protocol;
        }
    }
}
