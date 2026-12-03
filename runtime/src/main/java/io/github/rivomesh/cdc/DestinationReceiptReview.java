package io.github.rivomesh.cdc;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.recovery.FailureEvidence;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Instant;
import java.util.Collections;
import java.util.Map;

/** A read-only proof of the last acknowledged native receipt before a paused failed transaction. */
public final class DestinationReceiptReview {
    record Cut(String generation,long epoch,long acknowledged,long failedSequence,String failedRawHash,
                       String failedNormalizedHash,String precedingTransactionId,String precedingTransactionHash,
                       String progress,String nativeIdentityHash,
                       @JsonInclude(JsonInclude.Include.NON_NULL) JdbcPublicationAttempt.State deliveryAttempt){}

    private DestinationReceiptReview(){}

    public static boolean supports(PipelineConfig.Target target){
        TargetProduct product=target.product;
        if(product==TargetProduct.RABBITMQ)return target.messaging.rabbitReceiptStream;
        return product!=null&&product!=TargetProduct.STARROCKS&&(product.materialized()||product==TargetProduct.ACTIVEMQ_ARTEMIS
                ||product==TargetProduct.ACTIVEMQ_CLASSIC||product==TargetProduct.ROCKETMQ
                ||product==TargetProduct.REDIS_STREAMS||product==TargetProduct.NATS_JETSTREAM||product==TargetProduct.PULSAR);
    }

    public static Map<String,Object> inspect(PipelineConfig config,String targetId,long expectedErrorGeneration)throws Exception{
        if(config==null)throw new IllegalArgumentException("DESTINATION_RECEIPT_CONFIG_REQUIRED");
        PipelineConfig.Target target=config.targets.stream().filter(item->item.id.equals(targetId)).findFirst()
                .orElseThrow(()->new IllegalArgumentException("DESTINATION_RECEIPT_TARGET_UNKNOWN"));
        if(!supports(target))throw new IllegalArgumentException("DESTINATION_RECEIPT_TARGET_UNSUPPORTED");
        String code=errorPrefix(target);
        try(JdbcJournal journal=new JdbcJournal(config.existingJournalSettings())){
            journal.verifyIdentity(config.fingerprint(),config.subscribers());
            Cut before=cut(journal,targetId,expectedErrorGeneration,code);
            verifyNative(config,target,before);
            if(!before.equals(cut(journal,targetId,expectedErrorGeneration,code)))
                throw new IllegalStateException(code+"CUT_CHANGED");
            var result=new java.util.LinkedHashMap<String,Object>(Map.of("status","PRECEDING_RECEIPT_VERIFIED","target",targetId,"product",target.product.name(),"observedAt",Instant.now().toString(),
                    "epoch",Long.toString(before.epoch()),"errorGeneration",Long.toString(expectedErrorGeneration),
                    "acknowledgedSequence",Long.toString(before.acknowledged()),"failedSequence",Long.toString(before.failedSequence()),
                    "journalPrecedingTransactionSha256",before.precedingTransactionHash(),"nativeReceiptSha256",Codec.sha256(before.progress())));
            if(before.deliveryAttempt()!=null)result.put("deliveryAttempt",before.deliveryAttempt().name());
            return result;
        }
    }

    static String errorPrefix(PipelineConfig.Target target){
        return switch(target.product){
            case ACTIVEMQ_ARTEMIS->"ARTEMIS_RECOVERY_";
            case ACTIVEMQ_CLASSIC->"CLASSIC_RECOVERY_";
            default->target.product.name()+"_RECOVERY_";
        };
    }

    static void verifyNative(PipelineConfig config,PipelineConfig.Target target,Cut cut)throws Exception{
        String namespace=Collections.max(target.mappings.values());
        String event=MessageSink.eventId(config.pipelineId,cut.generation(),target.id,
                MessageSink.transactionEventKey(cut.precedingTransactionId(),namespace,"COMMIT"));
        switch(target.product){
            case CLICKHOUSE -> {
                var settings=config.clickHouseSettings(target,cut.generation());
                settings.http.connectTimeoutMillis=Math.min(settings.http.connectTimeoutMillis,3000);
                settings.http.requestTimeoutMillis=Math.min(settings.http.requestTimeoutMillis,3000);
                try(var materializer=new ClickHouseMaterializer(settings)){
                    materializer.verifyPrecedingCommit(cut.progress(),cut.nativeIdentityHash(),event);
                }
            }
            case DORIS -> {
                var settings=config.dorisSettings(target,cut.generation());
                settings.http.connectTimeoutMillis=Math.min(settings.http.connectTimeoutMillis,3000);
                settings.http.requestTimeoutMillis=Math.min(settings.http.requestTimeoutMillis,3000);
                try(var materializer=new DorisMaterializer(settings)){
                    materializer.verifyPrecedingCommit(cut.progress(),cut.nativeIdentityHash(),event);
                }
            }
            case HIVE -> {
                var settings=config.hiveSettings(target,cut.generation());
                settings.queryTimeoutSeconds=Math.min(settings.queryTimeoutSeconds,4);
                try(var materializer=new HiveMaterializer(settings)){
                    materializer.verifyPrecedingCommit(cut.progress(),cut.nativeIdentityHash(),event);
                }
            }
            case ACTIVEMQ_ARTEMIS -> {
                String binding=MessagePublishers.binding(config.pipelineId,target.id,cut.generation());
                try(var publisher=new ArtemisMessagePublisher(target,binding)){
                    publisher.verifyPrecedingCommit(cut.progress(),cut.nativeIdentityHash(),event);
                }
            }
            case ACTIVEMQ_CLASSIC -> {
                String binding=MessagePublishers.binding(config.pipelineId,target.id,cut.generation());
                try(var publisher=new ClassicMessagePublisher(target,binding)){
                    publisher.verifyPrecedingCommit(cut.progress(),cut.nativeIdentityHash(),event);
                }
            }
            case ROCKETMQ -> {
                String binding=MessagePublishers.binding(config.pipelineId,target.id,cut.generation());
                try(var publisher=new RocketMessagePublisher(target,binding)){
                    publisher.verifyPrecedingCommit(cut.progress(),cut.nativeIdentityHash(),event);
                }
            }
            case REDIS_STREAMS -> {
                String binding=MessagePublishers.binding(config.pipelineId,target.id,cut.generation());
                try(var publisher=new RedisMessagePublisher(target,binding)){
                    publisher.verifyPrecedingCommit(cut.progress(),cut.nativeIdentityHash(),event);
                }
            }
            case NATS_JETSTREAM -> {
                String binding=MessagePublishers.binding(config.pipelineId,target.id,cut.generation());
                try(var publisher=new JetStreamPublisher(MessagePublishers.jetStreamSettings(target, target.messaging), binding)){
                    publisher.verifyPrecedingCommit(cut.progress(),cut.nativeIdentityHash(),event);
                }
            }
            case PULSAR -> {
                String binding=MessagePublishers.binding(config.pipelineId,target.id,cut.generation());
                try(var publisher=new PulsarMessagePublisher(target,binding)){
                    publisher.verifyPrecedingCommit(cut.progress(),cut.nativeIdentityHash(),event);
                }
            }
            case RABBITMQ -> {
                String binding=MessagePublishers.binding(config.pipelineId,target.id,cut.generation());
                try(var publisher=new MessagePublishers.Rabbit(target,binding)){
                    publisher.verifyPrecedingCommit(cut.progress(),cut.nativeIdentityHash(),event);
                }
            }
            default -> throw new IllegalArgumentException("DESTINATION_RECEIPT_TARGET_UNSUPPORTED");
        }
    }

    static Cut cut(JdbcJournal journal,String target,long errorGeneration,String code)throws Exception{
        try(Connection c=journal.connect();RepairConnectionGuard deadline=new RepairConnectionGuard(c,10000)){
            c.setAutoCommit(false);
            Cut result=cut(journal,c,target,errorGeneration,code);
            deadline.verify();
            c.rollback();
            return result;
        }
    }

    static Cut cut(JdbcJournal journal,Connection c,String target,long errorGeneration,String code)throws Exception{
        Map<String,Object> job=journal.locked(c);
        if(!"PAUSED".equals(job.get("state"))||job.get("owner")!=null)
            throw new IllegalStateException(code+"REQUIRES_PIPELINE_PAUSED");
        Journal.FailureReview failure=new JdbcFailureReview(journal).inspect(c,target,errorGeneration,JdbcFailureReview.MAXIMUM_BYTES);
        if(failure.failure.phase!=SubscriberFailure.Phase.TARGET_APPLY||failure.failure.sequence!=failure.sequence
                ||failure.normalizedHash==null)
            throw new IllegalStateException(code+"REQUIRES_COMPLETE_APPLY_FAILURE");
        String publication=journal.table("publication"),transport=journal.table("publication_transport"),schema=journal.table("publication_schema");
        String sql="SELECT p.generation,p.epoch,p.stream_seq,p.transaction_id,p.transaction_hash,t.generation,t.payload,s.payload_hash FROM "+publication+" p"
                +" JOIN "+transport+" t ON t.pipeline_id=p.pipeline_id AND t.subscription_id=p.subscription_id"
                +" JOIN "+schema+" s ON s.pipeline_id=p.pipeline_id AND s.subscription_id=p.subscription_id AND s.table_id='_transport' AND s.schema_version=0"
                +" WHERE p.pipeline_id=? AND p.subscription_id=?";
        Cut result;
        try(PreparedStatement query=c.prepareStatement(sql)){
            query.setString(1,journal.settings.pipelineId);query.setString(2,target);
            try(ResultSet rows=query.executeQuery()){
                if(!rows.next())throw new IllegalStateException(code+"PRECEDING_RECEIPT_UNAVAILABLE");
                long sequence=rows.getLong(3);
                String transaction=rows.getString(4),hash=rows.getString(5),progress=rows.getString(7),identity=rows.getString(8);
                if(!failure.generation.equals(rows.getString(1))||!failure.generation.equals(rows.getString(6))
                        ||rows.getLong(2)!=failure.epoch||sequence<1||sequence!=failure.subscription.acknowledged
                        ||transaction==null||transaction.isBlank()||!FailureEvidence.hash(hash)||!FailureEvidence.hash(identity)
                        ||progress==null||progress.length()>2048)
                    throw new IllegalStateException(code+"PRECEDING_RECEIPT_UNAVAILABLE");
                var attempt=journal.settings.publicationAttemptTargets.contains(target)
                        ?JdbcPublicationAttempt.review(journal,c,target,failure.generation,sequence,
                            failure.failure.projectedHash):null;
                result=new Cut(failure.generation,failure.epoch,sequence,failure.sequence,failure.rawHash,
                        failure.normalizedHash,transaction,hash,progress,identity,attempt);
            }
        }
        return result;
    }
}
