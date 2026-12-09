package io.github.rivomesh.cdc;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.github.rivomesh.recovery.FailureEvidence;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Stable V1 Kafka notice envelope and the native transaction boundary used by the journal. */
public final class KafkaNoticeProtocol {
    private KafkaNoticeProtocol() {}

    public static final String KIND="RIVOMESH_KAFKA_FAILURE_OBSERVED_V1";
    public static final String SKIP_KIND="RIVOMESH_KAFKA_TRANSACTION_SKIPPED_V1";

    public record Topic(String name,String clusterSha256,String topicId) {
        public Topic {
            if(name==null||!name.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,248}")||!FailureEvidence.hash(clusterSha256)
                    ||topicId==null||!topicId.matches("[A-Za-z0-9_-]{22}")||!KafkaPhysicalReceipt.validTopicId(topicId))
                throw new IllegalArgumentException("KAFKA_NOTICE_TOPIC_INVALID");
        }
    }

    public record Failure(String pipeline,String target,String generation,long epoch,long errorGeneration,long sequence,String contentSha256) {
        public Failure {
            if(!validId(pipeline)||!validId(target)||generation==null||generation.isBlank()||generation.length()>128
                    ||epoch<0||errorGeneration<1||sequence<1||!FailureEvidence.hash(contentSha256))
                throw new IllegalArgumentException("KAFKA_NOTICE_FAILURE_INVALID");
        }
    }

    public record Plan(Failure failure,Topic topic,String precedingReceiptSha256,
                @JsonInclude(JsonInclude.Include.NON_NULL) String terminalApprovalSha256) {
        public Plan(Failure failure,Topic topic,String precedingReceiptSha256){
            this(failure,topic,precedingReceiptSha256,null);
        }
        public Plan {
            Objects.requireNonNull(failure);
            Objects.requireNonNull(topic);
            if(!FailureEvidence.hash(precedingReceiptSha256))throw new IllegalArgumentException("KAFKA_NOTICE_PRIOR_RECEIPT_REQUIRED");
            if(terminalApprovalSha256!=null&&!FailureEvidence.hash(terminalApprovalSha256))
                throw new IllegalArgumentException("KAFKA_NOTICE_TERMINAL_APPROVAL_INVALID");
        }

        public String kind(){return terminalApprovalSha256==null?KIND:SKIP_KIND;}
        public String id(){
            return Codec.sha256(Codec.encode(List.of(kind(),failure.pipeline(),failure.generation(),failure.target(),failure.sequence())));
        }
        public String hash(){return Codec.sha256(Codec.encode(this));}
        public String transactionalId(){return "rivomesh-kafka-notice-"+id();}
        public byte[] payload(){
            return Codec.encode(Map.of("kind",kind(),"noticeId",id(),"approvalScopeSha256",hash(),
                    "failedSequence",Long.toString(failure.sequence()))).getBytes(StandardCharsets.UTF_8);
        }
        public String payloadSha256(){return Codec.sha256(payload());}
    }

    public record Receipt(String noticeId,Topic topic,long offset,String payloadSha256) {}

    @FunctionalInterface
    public interface CommitAction {
        void run() throws Exception;
    }

    @FunctionalInterface
    public interface Authority {
        void verify() throws Exception;

        default void commit(CommitAction action) throws Exception {
            verify();
            action.run();
        }
    }

    public enum NoticeState { SENDING, COMMIT_INTENT, VERIFIED }

    public record LedgerEntry(NoticeState state, long number, Long offset) {
        public boolean hasCommitIntent() { return state != NoticeState.SENDING; }
        public boolean verified() { return state == NoticeState.VERIFIED; }
    }

    /** The host stores the intent and owns the journal lease and commit fence. */
    public interface Ledger {
        LedgerEntry existing(Plan plan) throws Exception;
        LedgerEntry start(Plan plan, Authority authority) throws Exception;
        void commitIntent(Plan plan, long attempt, long offset, Authority authority) throws Exception;
        void commitUnderFence(Plan plan, long attempt, long offset, Authority authority, Attempt producer) throws Exception;
        void retireAborted(Plan plan, LedgerEntry observed, Authority authority) throws Exception;
        Receipt recordRetained(Plan plan, Receipt receipt, Authority authority) throws Exception;
        Receipt recordVerified(Plan plan, Receipt receipt, Authority authority) throws Exception;
    }

    public interface Broker {
        /** Reads a pre-owned topic without a producer. A null offset searches its bounded retained history. */
        Receipt read(Plan plan,Long offset)throws Exception;
        Attempt begin(Plan plan)throws Exception;
        default String inspectControlTopic(Plan plan)throws Exception {
            throw new IllegalArgumentException("KAFKA_NOTICE_CONTROL_TOPIC_UNAVAILABLE");
        }
        default boolean confirmedAborted(Plan plan,long offset)throws Exception{return false;}
    }

    public interface Attempt extends AutoCloseable {
        long send(byte[] payload)throws Exception;
        void commit()throws Exception;
        @Override void close();
    }

    public static boolean validWriter(String clusterSha256,String topicId,List<String> endpoints,String username,String password){
        if(!FailureEvidence.hash(clusterSha256)||topicId==null||!topicId.matches("[A-Za-z0-9_-]{22}")
                ||!username(username)||password==null||password.isBlank()||password.length()>1024
                ||password.contains("${")||password.chars().anyMatch(Character::isISOControl)
                ||endpoints==null||endpoints.isEmpty()||endpoints.size()>8)return false;
        try {
            if(!KafkaPhysicalReceipt.validTopicId(topicId)||new HashSet<>(endpoints).size()!=endpoints.size())return false;
            for(String endpoint:endpoints){
                if(endpoint==null||endpoint.length()>256)return false;
                URI uri=URI.create("kafka://"+endpoint);
                if(uri.getHost()==null||uri.getPort()<1||uri.getPort()>65535||uri.getRawUserInfo()!=null
                        ||!"".equals(uri.getRawPath())||uri.getRawQuery()!=null||uri.getRawFragment()!=null)return false;
            }
        }catch(IllegalArgumentException invalid){return false;}
        return true;
    }

    private static boolean username(String user){return user!=null&&user.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}");}

    private static boolean validId(String value){return value!=null&&value.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}");}
}
