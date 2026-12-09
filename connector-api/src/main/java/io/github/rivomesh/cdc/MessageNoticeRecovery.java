package io.github.rivomesh.cdc;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.github.rivomesh.api.ConnectorProvider;

import java.util.List;

/** Native notice operations called from the host's approval and commit boundaries. */
public interface MessageNoticeRecovery {
    record Topic(String name, String clusterSha256, String topicId) {}

    record Failure(String pipeline, String target, String generation, long epoch, long errorGeneration,
                   long sequence, String contentSha256) {}

    /** The field names and order are shared with the persisted V1 terminal notice. */
    record Plan(Failure failure, Topic topic, String precedingReceiptSha256,
                @JsonInclude(JsonInclude.Include.NON_NULL) String terminalApprovalSha256) {}

    record Identity(String id, String hash, String payloadSha256) {}

    record Receipt(String noticeId, Topic topic, long offset, String payloadSha256) {}

    record Writer(List<String> endpoints, String username, String password) {
        public Writer { endpoints = List.copyOf(endpoints); }
        @Override public String toString() { return "Message notice writer"; }
    }

    record WriterScope(String clusterSha256, String controlName, String approvalSha256,
                       String businessTopicSha256, String controlTopicSha256) {}

    record WriterReview(String status, String code,
                        @JsonInclude(JsonInclude.Include.NON_NULL) String evidenceSha256,
                        @JsonInclude(JsonInclude.Include.NON_NULL) Boolean physicalTransactionsReady) {
        public WriterReview(String status, String code) { this(status, code, null, null); }
    }

    record WriterApproval(String target, Topic topic, String approvalSha256,
                          String businessTopicSha256, String controlTopicSha256) {}

    @FunctionalInterface
    interface CommitAction { void run() throws Exception; }

    @FunctionalInterface
    interface Fence {
        void verify() throws Exception;

        default void commit(CommitAction action) throws Exception {
            verify();
            action.run();
        }
    }

    interface Ledger {
        Plan prepare(String target, long errorGeneration, Topic topic, String precedingReceiptSha256,
                     String terminalApprovalSha256, Fence fence) throws Exception;

        void provision() throws Exception;

        Publication publication(ConnectorProvider provider, ConnectorProvider.Settings settings,
                                Writer writer);
    }

    @FunctionalInterface
    interface Publication {
        Receipt publish(Plan plan, String approvedHash, Fence fence) throws Exception;
    }

    @FunctionalInterface
    interface InspectWriter {
        WriterReview inspect(WriterScope scope,
                Writer writer) throws InterruptedException;
    }

    void validateTopic(Topic topic);

    boolean supportsTarget(ConnectorProvider provider);

    WriterReview inspectTargetWriter(ConnectorProvider provider, ConnectorProvider.Settings settings, WriterScope scope,
                                     Writer writer) throws InterruptedException;

    boolean validWriter(String clusterSha256, String topicId, List<String> endpoints, String username, String password);

    WriterReview inspectWriter(String target, WriterApproval approval, String clusterSha256,
            String topicId, List<String> endpoints, String username, String password, InspectWriter inspector)
            throws InterruptedException;

    Identity identify(Plan plan);

    Ledger ledger(MessageNoticeJournal journal);

    Receipt read(ConnectorProvider provider, ConnectorProvider.Settings settings, Plan plan, long offset) throws Exception;

    String inspectTopic(ConnectorProvider provider, ConnectorProvider.Settings settings, Plan plan) throws Exception;
}
