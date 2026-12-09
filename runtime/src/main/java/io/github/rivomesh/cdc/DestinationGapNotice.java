package io.github.rivomesh.cdc;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.recovery.SkipPlan;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Publishes a reviewed unresolved gap to a dedicated broker resource. */
public final class DestinationGapNotice {
    public static final String KIND=MessageEvent.DESTINATION_GAP_OBSERVED;
    public static final String SKIPPED_KIND=MessageEvent.DESTINATION_TRANSACTION_SKIPPED;
    private static final String LEDGER="destination_gap_notice";
    private static final String QUEUE_PREFIX="rm_gap";

    private DestinationGapNotice(){}

    public record Plan(String pipeline,String generation,String target,String product,String configurationSha256,
                       long epoch,long errorGeneration,long acknowledgedSequence,long failedSequence,
                       String failureSha256,String predecessorSha256,String resource,
                       String nativeCutSha256,
                       @JsonInclude(JsonInclude.Include.NON_NULL) String skipPlanId,
                       @JsonInclude(JsonInclude.Include.NON_NULL) String skipPlanSha256) {
        String kind(){return skipPlanId==null?KIND:SKIPPED_KIND;}
        public String digest(){return Codec.sha256(Codec.encode(this));}
        public String noticeId(){return "rivomesh-gap-"+digest();}
    }

    public record Receipt(Plan plan,String noticeId,String payloadSha256,String transportIdentity,
                          String transportProgress) {}

    public static boolean supports(PipelineConfig.Target target){
        return target.product!=null&&target.product.messaging()&&!target.physicalMessageTarget()
                &&target.messaging!=null&&target.messaging.gapNotice&&DestinationReceiptReview.supports(target);
    }

    public static Map<String,Object> review(PipelineConfig config,String targetId,long errorGeneration)throws Exception{
        var target=target(config,targetId);
        try(JdbcJournal journal=new JdbcJournal(config.existingJournalSettings())){
            journal.verifyIdentity(config.fingerprint(),config.subscribers());
            String error=DestinationReceiptReview.errorPrefix(target);
            var cut=DestinationReceiptReview.cut(journal,target.id,errorGeneration,error);
            DestinationReceiptReview.verifyNative(config,target,cut);
            if(!cut.equals(DestinationReceiptReview.cut(journal,target.id,errorGeneration,error)))
                throw new IllegalStateException("DESTINATION_GAP_CUT_CHANGED");
            Plan plan=plan(config,target,errorGeneration,cut);
            return Map.of("state","REVIEWED","plan",plan,"sha256",plan.digest(),"noticeId",plan.noticeId());
        }
    }

    public static Map<String,Object> dispatch(PipelineConfig config,String targetId,long errorGeneration,
                                             String approvedSha256,Runnable authorize)throws Exception{
        if(approvedSha256==null||!approvedSha256.matches("[a-f0-9]{64}"))
            throw new IllegalArgumentException("DESTINATION_GAP_APPROVAL_REQUIRED");
        var target=target(config,targetId);
        try(JdbcJournal journal=new JdbcJournal(config.existingJournalSettings())){
            journal.verifyIdentity(config.fingerprint(),config.subscribers());
            String error=DestinationReceiptReview.errorPrefix(target);
            var preview=DestinationReceiptReview.cut(journal,target.id,errorGeneration,error);
            if(!approvedSha256.equals(plan(config,target,errorGeneration,preview).digest()))
                throw new IllegalStateException("DESTINATION_GAP_APPROVAL_CHANGED");
            authorize.run();
            ensureLedger(journal);
            try(Connection c=journal.connect();RepairConnectionGuard deadline=new RepairConnectionGuard(c,45000)){
                c.setAutoCommit(false);
                journal.requirePhysicalEvidenceTable(c,LEDGER);
                var cut=DestinationReceiptReview.cut(journal,c,target.id,errorGeneration,error);
                Plan plan=plan(config,target,errorGeneration,cut);
                if(!approvedSha256.equals(plan.digest()))
                    throw new IllegalStateException("DESTINATION_GAP_APPROVAL_CHANGED");
                Receipt prior=read(journal,c,plan,true);
                if(prior!=null){
                    authorize.run();
                    c.rollback();
                    return Map.of("state","REPLAYED","receipt",prior);
                }
                DestinationReceiptReview.verifyNative(config,target,cut);
                Receipt previous=read(journal,c,plan,false);
                if(previous!=null&&(!previous.plan().resource().equals(plan.resource())
                        ||!previous.plan().configurationSha256().equals(plan.configurationSha256())))
                    throw new IllegalStateException("DESTINATION_GAP_RESOURCE_CHANGED");
                authorize.run();
                Receipt receipt=publish(target,plan,previous,deadline,authorize);
                append(journal,c,receipt);
                deadline.verify();
                authorize.run();
                c.commit();
                return Map.of("state","BROKER_CONFIRMED","receipt",receipt);
            }
        }
    }

    private static PipelineConfig.Target target(PipelineConfig config,String id){
        return config.targets.stream().filter(t->t.id.equals(id)&&supports(t)).findFirst()
                .orElseThrow(()->new IllegalArgumentException("DESTINATION_GAP_TARGET_UNSUPPORTED"));
    }

    private static Plan plan(PipelineConfig config,PipelineConfig.Target target,long errorGeneration,
                             DestinationReceiptReview.Cut cut){
        return plan(config,target,errorGeneration,cut,null);
    }

    private static Plan plan(PipelineConfig config,PipelineConfig.Target target,long errorGeneration,
                             DestinationReceiptReview.Cut cut,SkipPlan skip){
        String kind=skip==null?KIND:SKIPPED_KIND;
        String binding=noticeBinding(kind,config.pipelineId,target.id,cut.generation());
        String suffix=binding.substring("rivomesh:".length());
        String name=QUEUE_PREFIX+"_"+suffix.substring(0,24);
        String route = switch (BrokerMessageBindings.gapRoute(target.productId())) {
            case DOT_BINDING -> QUEUE_PREFIX+"."+suffix;
            case PROVIDER_MAPPING -> BrokerMessageBindings.physicalDestination(target.productId(),QUEUE_PREFIX,binding);
            case TOPIC_NAMESPACE -> target.messaging.topic.substring(0,target.messaging.topic.lastIndexOf('/')+1)+name;
            case GENERATED -> name;
        };
        for(var existing:config.targets){
            if(existing.mappings.containsValue(route)||existing.messaging!=null
                    &&(route.equals(existing.messaging.stream)||route.equals(existing.messaging.topic)
                       ||existing.messaging.topic!=null&&existing.messaging.topic.endsWith("/"+route)))
                throw new IllegalStateException("DESTINATION_GAP_RESOURCE_COLLISION");
        }
        return new Plan(config.pipelineId,cut.generation(),target.id,target.productId(),config.fingerprint(),
                cut.epoch(),errorGeneration,cut.acknowledged(),cut.failedSequence(),
                cut.failedNormalizedHash(),cut.precedingTransactionHash(),route,Codec.sha256(Codec.encode(cut)),
                skip==null?null:skip.id,skip==null?null:skip.hash());
    }

    private static String noticeBinding(String kind,String pipeline,String target,String generation){
        return "rivomesh:"+Codec.sha256(Codec.encode(List.of(kind,pipeline,target,generation)));
    }

    static Receipt publishSkip(PipelineConfig config,PipelineConfig.Target target,DestinationReceiptReview.Cut cut,
                               SkipPlan skip,Receipt previous,RepairConnectionGuard deadline)throws Exception{
        Plan plan=plan(config,target,skip.errorGeneration,cut,skip);
        if(previous!=null&&(!SKIPPED_KIND.equals(previous.plan().kind())
                ||!plan.resource().equals(previous.plan().resource())
                ||!plan.configurationSha256().equals(previous.plan().configurationSha256())))
            throw new IllegalStateException("DESTINATION_GAP_RESOURCE_CHANGED");
        return publish(target,plan,previous,deadline,()->{});
    }

    public static void verifySkipReceipt(SkipPlan skip,Receipt receipt){
        if(receipt==null||receipt.plan()==null)throw new IllegalStateException("MESSAGE_SKIP_RECEIPT_INVALID");
        Plan plan=receipt.plan();
        if(!SKIPPED_KIND.equals(plan.kind())||!skip.id.equals(plan.skipPlanId())||!skip.hash().equals(plan.skipPlanSha256())
                ||!skip.pipelineId.equals(plan.pipeline())||!skip.generation.equals(plan.generation())
                ||!skip.subscriptionId.equals(plan.target())||!skip.fingerprint.equals(plan.configurationSha256())
                ||skip.sequence!=plan.failedSequence()||skip.acknowledged!=plan.acknowledgedSequence()
                ||skip.errorGeneration!=plan.errorGeneration()||skip.epoch!=plan.epoch()
                ||!skip.normalizedHash.equals(plan.failureSha256())||!skip.messageCutSha256.equals(plan.nativeCutSha256())
                ||!java.util.Objects.equals(skip.expectedCheckpoint.transactionHash,plan.predecessorSha256())
                ||!plan.noticeId().equals(receipt.noticeId())||!Codec.sha256(payload(plan)).equals(receipt.payloadSha256())
                ||receipt.transportProgress()==null||receipt.transportProgress().isBlank()
                ||receipt.transportProgress().length()>2048||receipt.transportIdentity()==null||receipt.transportIdentity().isBlank())
            throw new IllegalStateException("MESSAGE_SKIP_RECEIPT_INVALID");
    }

    private static Receipt publish(PipelineConfig.Target target,Plan plan,Receipt previous,
                                   RepairConnectionGuard deadline,Runnable authorize)throws Exception{
        var message=new ConfirmedPublisher.Message();
        message.id=plan.noticeId();
        message.key=message.id;
        message.destination=destination(target,plan);
        message.headers.put("rivomesh_kind",plan.kind());
        message.headers.put("rivomesh_event_id",message.id);
        message.body=payload(plan);
        try(var publisher=openNotice(target,plan)){
            if(previous==null)publisher.prepare(Set.of(message.destination));
            else {
                publisher.resumeProgress(previous.transportProgress());
                publisher.require(Set.of(message.destination));
            }
            String identity=publisher.identity();
            if(identity==null||identity.isBlank()
                    ||previous!=null&&!identity.equals(previous.transportIdentity()))
                throw new IllegalStateException("DESTINATION_GAP_RESOURCE_CHANGED");
            deadline.verify();
            authorize.run();
            publisher.publish(List.of(message));
            String progress=publisher.confirmedProgress();
            if(progress==null||progress.isBlank()||progress.length()>2048)
                throw new IllegalStateException("DESTINATION_GAP_CONFIRMATION_UNCERTAIN");
            return new Receipt(plan,message.id,Codec.sha256(message.body),identity,progress);
        }
    }

    public static void verifyRetainedSkip(PipelineConfig config,PipelineConfig.Target target,Receipt retained)throws Exception{
        var plan=retained.plan();
        if(!supports(target)||!SKIPPED_KIND.equals(plan.kind())||!target.id.equals(plan.target())
                ||!config.pipelineId.equals(plan.pipeline())||!config.fingerprint().equals(plan.configurationSha256())
                ||!target.productId().equals(plan.product()))
            throw new IllegalStateException("MESSAGE_SKIP_RECEIPT_SCOPE_CHANGED");
        try(var publisher=openNotice(target,plan)){
            publisher.verifyRetained(retained.transportProgress(),Codec.sha256(retained.transportIdentity()),
                    retained.noticeId(),plan.kind());
            publisher.require(Set.of(destination(target,plan)));
        }
    }

    private static String destination(PipelineConfig.Target target,Plan plan){
        var profile = MessageConnectorV1.destination(target.productId());
        return profile != null && profile.noticeSuffix() != null ? plan.resource() + profile.noticeSuffix() : plan.resource();
    }

    private static ConfirmedPublisher openNotice(PipelineConfig.Target target,Plan plan)throws Exception{
        PipelineConfig.Target notification=Codec.decode(Codec.encode(target),PipelineConfig.Target.class);
        var settings=notification.messaging;
        settings.connectTimeoutMillis=Math.min(3000,settings.connectTimeoutMillis);
        settings.requestTimeoutMillis=Math.min(5000,settings.requestTimeoutMillis);
        switch (BrokerMessageBindings.gapRoute(target.productId())) {
            case DOT_BINDING -> settings.stream=QUEUE_PREFIX;
            case TOPIC_NAMESPACE -> settings.topic=plan.resource();
            case PROVIDER_MAPPING -> settings.topic=QUEUE_PREFIX;
            case GENERATED -> {
                var legacy = MessageConnectorV1.destination(target.productId());
                if (legacy != null) {
                    settings.stream=plan.resource();
                    if (legacy.noticeSuffix() != null) notification.mappings=Map.of("recovery",plan.resource());
                }
            }
        }
        return MessagePublishers.open(notification,noticeBinding(plan.kind(),plan.pipeline(),target.id,plan.generation()));
    }

    private static byte[] payload(Plan plan){
        var body=new java.util.TreeMap<String,Object>(Map.of("kind",plan.kind(),"noticeId",plan.noticeId(),
                "pipeline",plan.pipeline(),"generation",plan.generation(),"target",plan.target(),
                "failedSequence",plan.failedSequence(),"acknowledgedSequence",plan.acknowledgedSequence(),
                "approvalScopeSha256",plan.digest()));
        if(plan.skipPlanId()!=null){
            body.put("operationId",plan.skipPlanId());
            body.put("skipPlanSha256",plan.skipPlanSha256());
        }
        return Codec.encode(body).getBytes(StandardCharsets.UTF_8);
    }

    private static void ensureLedger(JdbcJournal journal)throws Exception{
        try(Connection c=journal.connect()){
            journal.ddl(c,"CREATE TABLE IF NOT EXISTS "+journal.table(LEDGER)
                    +" (pipeline_id VARCHAR(128) NOT NULL, generation VARCHAR(128) NOT NULL, target_id VARCHAR(128) NOT NULL,"
                    +" failed_sequence BIGINT NOT NULL, error_generation BIGINT NOT NULL, notice_id VARCHAR(96) NOT NULL,"
                    +" payload "+journal.text()+" NOT NULL, payload_hash VARCHAR(64) NOT NULL,"
                    +" PRIMARY KEY (pipeline_id,generation,target_id,failed_sequence,error_generation))");
        }
    }

    private static Receipt read(JdbcJournal journal,Connection c,Plan plan,boolean exact)throws Exception{
        String where=exact?" AND failed_sequence=? AND error_generation=?"
                :" ORDER BY failed_sequence DESC,error_generation DESC LIMIT 1";
        try(var query=c.prepareStatement("SELECT notice_id,payload,payload_hash FROM "+journal.table(LEDGER)
                +" WHERE pipeline_id=? AND generation=? AND target_id=?"+where)){
            query.setString(1,plan.pipeline());
            query.setString(2,plan.generation());
            query.setString(3,plan.target());
            if(exact){
                query.setLong(4,plan.failedSequence());
                query.setLong(5,plan.errorGeneration());
            }
            try(var rows=query.executeQuery()){
                if(!rows.next())return null;
                String document=rows.getString(2);
                if(!Codec.sha256(document).equals(rows.getString(3)))
                    throw new IllegalStateException("DESTINATION_GAP_RECEIPT_INVALID");
                Receipt receipt=Codec.decode(document,Receipt.class);
                Plan recorded=receipt.plan();
                if(!recorded.noticeId().equals(rows.getString(1))||!recorded.noticeId().equals(receipt.noticeId())
                        ||!Codec.sha256(payload(recorded)).equals(receipt.payloadSha256())
                        ||!plan.pipeline().equals(recorded.pipeline())||!plan.generation().equals(recorded.generation())
                        ||!plan.target().equals(recorded.target())||exact&&!plan.equals(recorded))
                    throw new IllegalStateException("DESTINATION_GAP_RECEIPT_INVALID");
                return receipt;
            }
        }
    }

    private static void append(JdbcJournal journal,Connection c,Receipt receipt)throws Exception{
        Plan plan=receipt.plan();
        String document=Codec.encode(receipt);
        JdbcJournal.execute(c,"INSERT INTO "+journal.table(LEDGER)
                        +" (pipeline_id,generation,target_id,failed_sequence,error_generation,notice_id,payload,payload_hash)"
                        +" VALUES (?,?,?,?,?,?,?,?)",plan.pipeline(),plan.generation(),plan.target(),plan.failedSequence(),
                plan.errorGeneration(),receipt.noticeId(),document,Codec.sha256(document));
    }
}
