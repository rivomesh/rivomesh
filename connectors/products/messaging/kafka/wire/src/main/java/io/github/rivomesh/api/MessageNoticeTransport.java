package io.github.rivomesh.api;

import io.github.rivomesh.cdc.KafkaNoticeProtocol;

import java.util.List;

/** Broker-side notice operations. The host owns the durable intent and its commit fence. */
public interface MessageNoticeTransport {
    record Writer(List<String> endpoints, String username, String password) {
        public Writer { endpoints = List.copyOf(endpoints); }
        @Override public String toString() { return "Message notice writer"; }
    }

    record WriterScope(String clusterSha256, String controlName, String approvalSha256,
                       String businessTopicSha256, String controlTopicSha256) {}
    record WriterReview(String status, String code,
                        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                        String evidenceSha256,
                        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                        Boolean physicalTransactionsReady) {
        public WriterReview(String status, String code) { this(status, code, null, null); }
    }

    WriterReview inspectNoticeWriter(ConnectorProvider.Settings target, WriterScope scope, Writer writer)
            throws InterruptedException;

    @FunctionalInterface
    interface Publication {
        KafkaNoticeProtocol.Receipt publish(KafkaNoticeProtocol.Ledger ledger, KafkaNoticeProtocol.Plan plan,
                                            String approvedHash, KafkaNoticeProtocol.Authority authority) throws Exception;
    }

    default Publication publication(ConnectorProvider.Settings target, Writer writer) {
        throw new IllegalStateException("KAFKA_NOTICE_WRITER_NATIVE_AUTHORIZATION_UNAVAILABLE");
    }

    KafkaNoticeProtocol.Broker noticeBroker(ConnectorProvider.Settings target, Writer writer);
}
