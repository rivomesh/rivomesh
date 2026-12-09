package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorProvider;
import io.github.rivomesh.api.MessageNoticeTransport;

import java.util.List;

/** Translates the host's approval intent into the retained Kafka V1 protocol. */
final class KafkaNoticeRecovery implements MessageNoticeRecovery {
    @Override public void validateTopic(Topic topic) { nativeTopic(topic); }

    @Override public boolean validWriter(String clusterSha256, String topicId, List<String> endpoints,
                                         String username, String password) {
        return KafkaNoticeProtocol.validWriter(clusterSha256, topicId, endpoints, username, password);
    }

    @Override public boolean supportsTarget(ConnectorProvider provider) {
        return provider instanceof MessageNoticeTransport;
    }

    @Override public WriterReview inspectTargetWriter(ConnectorProvider provider, ConnectorProvider.Settings settings,
            WriterScope scope, Writer writer) throws InterruptedException {
        if (!(provider instanceof MessageNoticeTransport transport)) return null;
        var result = transport.inspectNoticeWriter(settings, new MessageNoticeTransport.WriterScope(scope.clusterSha256(),
                scope.controlName(), scope.approvalSha256(), scope.businessTopicSha256(), scope.controlTopicSha256()), nativeWriter(writer));
        return result == null ? null : new WriterReview(result.status(), result.code(), result.evidenceSha256(),
                result.physicalTransactionsReady());
    }

    @Override public WriterReview inspectWriter(String target, WriterApproval approval,
            String clusterSha256, String topicId, List<String> endpoints, String username, String password,
            InspectWriter inspector) throws InterruptedException {
        var reviewed = approval == null ? null : new KafkaNoticeWriterReview.ApprovedWriter(approval.target(),
                nativeTopic(approval.topic()), approval.approvalSha256(), approval.businessTopicSha256(),
                approval.controlTopicSha256());
        var result = KafkaNoticeWriterReview.inspect(target, reviewed, clusterSha256, topicId, endpoints,
                username, password, (scope, writer) -> {
                    var review = inspector.inspect(new WriterScope(scope.clusterSha256(), scope.controlName(),
                            scope.approvalSha256(), scope.businessTopicSha256(), scope.controlTopicSha256()),
                            new Writer(writer.endpoints(), writer.username(), writer.password()));
                    return review == null ? null : new MessageNoticeTransport.WriterReview(review.status(), review.code(),
                            review.evidenceSha256(), review.physicalTransactionsReady());
                });
        return new WriterReview(result.status(), result.code(), result.evidenceSha256(),
                result.physicalTransactionsReady());
    }

    @Override public Identity identify(Plan plan) {
        var nativePlan = nativePlan(plan);
        return new Identity(nativePlan.id(), nativePlan.hash(), nativePlan.payloadSha256());
    }

    @Override public Ledger ledger(MessageNoticeJournal journal) {
        var ledger = new JdbcKafkaNoticeLedger(journal);
        return new Ledger() {
            @Override public Plan prepare(String target, long errorGeneration, Topic topic, String precedingReceiptSha256,
                                          String terminalApprovalSha256, Fence fence) throws Exception {
                var plan = ledger.prepare(target, errorGeneration, nativeTopic(topic), precedingReceiptSha256,
                        terminalApprovalSha256, authority(fence));
                var failure = plan.failure();
                return new Plan(new Failure(failure.pipeline(), failure.target(), failure.generation(), failure.epoch(),
                        failure.errorGeneration(), failure.sequence(), failure.contentSha256()),
                        hostTopic(plan.topic()), plan.precedingReceiptSha256(), plan.terminalApprovalSha256());
            }

            @Override public void provision() throws Exception { ledger.provision(); }

            @Override public Publication publication(ConnectorProvider provider, ConnectorProvider.Settings settings,
                    Writer writer) {
                var publication = transport(provider).publication(settings, nativeWriter(writer));
                return (plan, approvedHash, fence) ->
                        hostReceipt(publication.publish(ledger, nativePlan(plan), approvedHash, authority(fence)));
            }
        };
    }

    @Override public Receipt read(ConnectorProvider provider, ConnectorProvider.Settings settings, Plan plan,
                                  long offset) throws Exception {
        return hostReceipt(transport(provider).noticeBroker(settings, null).read(nativePlan(plan), offset));
    }

    @Override public String inspectTopic(ConnectorProvider provider, ConnectorProvider.Settings settings, Plan plan)
            throws Exception {
        return transport(provider).noticeBroker(settings, null).inspectControlTopic(nativePlan(plan));
    }

    private static MessageNoticeTransport.Writer nativeWriter(Writer writer) {
        return new MessageNoticeTransport.Writer(writer.endpoints(), writer.username(), writer.password());
    }

    private static MessageNoticeTransport transport(ConnectorProvider provider) {
        if (provider instanceof MessageNoticeTransport transport) return transport;
        throw new IllegalArgumentException("KAFKA_NOTICE_TARGET_UNSUPPORTED");
    }

    private static KafkaNoticeProtocol.Authority authority(Fence fence) {
        return new KafkaNoticeProtocol.Authority() {
            @Override public void verify() throws Exception { fence.verify(); }

            @Override public void commit(KafkaNoticeProtocol.CommitAction action) throws Exception {
                fence.commit(action::run);
            }
        };
    }

    private static KafkaNoticeProtocol.Plan nativePlan(Plan plan) {
        var failure = plan.failure();
        return new KafkaNoticeProtocol.Plan(new KafkaNoticeProtocol.Failure(failure.pipeline(), failure.target(),
                failure.generation(), failure.epoch(), failure.errorGeneration(), failure.sequence(),
                failure.contentSha256()), nativeTopic(plan.topic()), plan.precedingReceiptSha256(),
                plan.terminalApprovalSha256());
    }

    private static KafkaNoticeProtocol.Topic nativeTopic(Topic topic) {
        return new KafkaNoticeProtocol.Topic(topic.name(), topic.clusterSha256(), topic.topicId());
    }

    private static Topic hostTopic(KafkaNoticeProtocol.Topic topic) {
        return new Topic(topic.name(), topic.clusterSha256(), topic.topicId());
    }

    private static Receipt hostReceipt(KafkaNoticeProtocol.Receipt receipt) {
        return receipt == null ? null : new Receipt(receipt.noticeId(), hostTopic(receipt.topic()), receipt.offset(),
                receipt.payloadSha256());
    }
}
