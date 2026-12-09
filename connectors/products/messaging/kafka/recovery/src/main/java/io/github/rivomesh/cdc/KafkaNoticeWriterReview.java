package io.github.rivomesh.cdc;

import io.github.rivomesh.api.MessageNoticeTransport;

import java.util.List;

/** Combines the host's reviewed notice scope with the product's native ACL inspection. */
public final class KafkaNoticeWriterReview {
    private KafkaNoticeWriterReview() {}

    public record Result(String status,String code,
                         @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                         String evidenceSha256,
                         @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                         Boolean physicalTransactionsReady) {
        public Result(String status,String code){this(status,code,null,null);}
        public Result(String status,String code,String evidenceSha256){this(status,code,evidenceSha256,null);}
        public static Result notConfigured(){return new Result("NOT_CONFIGURED","KAFKA_NOTICE_WRITER_NOT_CONFIGURED");}
    }

    record ApprovedWriter(String target, KafkaNoticeProtocol.Topic topic, String approvalSha256,
                          String businessTopicSha256, String controlTopicSha256) {}

    @FunctionalInterface
    interface Inspector {
        MessageNoticeTransport.WriterReview inspect(MessageNoticeTransport.WriterScope scope,
                MessageNoticeTransport.Writer writer) throws InterruptedException;
    }

    static Result inspect(String target, ApprovedWriter approval, String clusterSha256, String topicId,
                          List<String> endpoints, String username, String password, Inspector inspector)
            throws InterruptedException {
        if (approval == null || !approval.target().equals(target)
                || !approval.topic().clusterSha256().equals(clusterSha256) || !approval.topic().topicId().equals(topicId)
                || !KafkaNoticeProtocol.validWriter(clusterSha256, topicId, endpoints, username, password)
                || approval.businessTopicSha256().equals(approval.controlTopicSha256()))
            return new Result("BLOCKED", "KAFKA_NOTICE_WRITER_SCOPE_UNVERIFIED");
        var scope = new MessageNoticeTransport.WriterScope(clusterSha256, approval.topic().name(),
                approval.approvalSha256(), approval.businessTopicSha256(), approval.controlTopicSha256());
        var review = inspector.inspect(scope, new MessageNoticeTransport.Writer(endpoints, username, password));
        return review == null ? new Result("BLOCKED", "KAFKA_NOTICE_WRITER_NATIVE_AUTHORIZATION_UNAVAILABLE")
                : new Result(review.status(), review.code(), review.evidenceSha256(), review.physicalTransactionsReady());
    }
}
