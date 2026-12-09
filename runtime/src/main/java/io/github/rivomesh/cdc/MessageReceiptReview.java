package io.github.rivomesh.cdc;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.annotation.JsonNaming;
import io.github.rivomesh.MessageRecoveryV1;
import io.github.rivomesh.api.MessagePublicationReview;
import io.github.rivomesh.recovery.FailureEvidence;

import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/** Retained V1 receipt format and native publication evidence checks. */
public final class MessageReceiptReview {
    public static final String VERIFIED = MessageRecoveryV1.name("PRECEDING_RECEIPTS_VERIFIED");
    private static final int MAXIMUM_OFFSETS = 512;

    private MessageReceiptReview() {}

    public record Receipt(String namespace,String offset,String payloadSha256){
        public Receipt {
            if(namespace==null||!namespace.matches("[A-Za-z][A-Za-z0-9_]{0,62}")
                    ||decimal(offset)<0||!FailureEvidence.hash(payloadSha256))
                throw rejected(MessageRecoveryV1.RECOVERY_OBSERVATION_INVALID);
        }
    }
    @JsonNaming(MessageRecoveryV1.PropertyNames.class)
    public record OriginalFailure(String journalGeneration,String contentSha256,String brokerClusterSha256) {
        public OriginalFailure {
            if(journalGeneration==null||journalGeneration.isBlank()||journalGeneration.length()>128
                    ||!FailureEvidence.hash(contentSha256)||!FailureEvidence.hash(brokerClusterSha256))
                throw rejected(MessageRecoveryV1.RECOVERY_OBSERVATION_INVALID);
        }
    }
    public record Observation(String status,String target,String observedAt,String epoch,String errorGeneration,
                              String acknowledgedSequence,String failedSequence,String observedTopicIdentitySha256,
                              List<Receipt> nativeReceipts,
                              @JsonInclude(JsonInclude.Include.NON_NULL) OriginalFailure originalFailure,
                              @JsonInclude(JsonInclude.Include.NON_NULL) String deliveryAttempt){
        public Observation(String status,String target,String observedAt,String epoch,String errorGeneration,
                           String acknowledgedSequence,String failedSequence,String observedTopicIdentitySha256,
                           List<Receipt> nativeReceipts){
            this(status,target,observedAt,epoch,errorGeneration,acknowledgedSequence,failedSequence,
                    observedTopicIdentitySha256,nativeReceipts,null,null);
        }
        public Observation(String status,String target,String observedAt,String epoch,String errorGeneration,
                           String acknowledgedSequence,String failedSequence,String observedTopicIdentitySha256,
                           List<Receipt> nativeReceipts,OriginalFailure originalFailure){
            this(status,target,observedAt,epoch,errorGeneration,acknowledgedSequence,failedSequence,
                    observedTopicIdentitySha256,nativeReceipts,originalFailure,null);
        }
        public Observation {
            if(!VERIFIED.equals(status)||target==null||!target.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                    ||observedAt==null||observedAt.length()>40||decimal(epoch)<0||decimal(errorGeneration)<0
                    ||decimal(acknowledgedSequence)<1||decimal(failedSequence)<=decimal(acknowledgedSequence)
                    ||!FailureEvidence.hash(observedTopicIdentitySha256)||nativeReceipts==null
                    ||nativeReceipts.isEmpty()||nativeReceipts.size()>MAXIMUM_OFFSETS/2
                    ||deliveryAttempt!=null&&(originalFailure==null||!Set.of("IDLE","REJECTED_BEFORE_SEND","SEND_ATTEMPTED").contains(deliveryAttempt)))
                throw rejected(MessageRecoveryV1.RECOVERY_OBSERVATION_INVALID);
            Instant.parse(observedAt);
            nativeReceipts=List.copyOf(nativeReceipts);
            Set<String> namespaces=new TreeSet<>(),offsets=new TreeSet<>();
            for(Receipt receipt:nativeReceipts){
                if(!namespaces.add(receipt.namespace())||!offsets.add(receipt.offset()))
                    throw rejected(MessageRecoveryV1.RECOVERY_OBSERVATION_INVALID);
            }
        }

        public boolean matches(String targetId,long expectedErrorGeneration){
            return target.equals(targetId)&&errorGeneration.equals(Long.toString(expectedErrorGeneration));
        }
    }
    static Observation observe(String target, long errorGeneration, long epoch, long acknowledged, long failedSequence,
                               OriginalFailure originalFailure, String deliveryAttempt,
                               MessagePublicationReview.Proof proof) {
        return new Observation(VERIFIED, target, Instant.now().toString(), Long.toString(epoch),
                Long.toString(errorGeneration), Long.toString(acknowledged), Long.toString(failedSequence),
                proof.topicIdentitySha256(), proof.receipts().stream()
                        .map(row -> new Receipt(row.namespace(), row.offset(), row.payloadSha256())).toList(),
                originalFailure, deliveryAttempt);
    }

    static String failureContentSha256(String fingerprint, long failureEpoch, String rawHash, String normalizedHash,
                                       String projectedHash) {
        if (!FailureEvidence.hash(rawHash) || !FailureEvidence.hash(normalizedHash)
                || !FailureEvidence.hash(projectedHash)) return null;
        return Codec.sha256(Codec.encode(List.of(fingerprint, failureEpoch, rawHash, normalizedHash, projectedHash)));
    }

    private static long decimal(String value){
        if(value==null||!value.matches("0|[1-9][0-9]{0,18}"))return -1;
        try{return Long.parseLong(value);}
        catch(NumberFormatException outOfRange){return -1;}
    }

    private static IllegalStateException rejected(String code) {
        return new IllegalStateException(code);
    }
}
