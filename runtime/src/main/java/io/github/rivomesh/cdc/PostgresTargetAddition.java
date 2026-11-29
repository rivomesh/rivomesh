package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.MysqlCdcSource;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.Sql;
import io.github.rivomesh.api.SourcePosition;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

/** Adds one supported message target for CDC only at a stopped MySQL flow's captured cut. */
public final class PostgresTargetAddition {
    private PostgresTargetAddition() {}

    public record Result(String code,String targetId,String generation,long startSequence,SourcePosition startPosition) {}
    public enum ReviewStatus { READY, BLOCKED, ALREADY_APPLIED }
    public record Review(ReviewStatus status,String code,String targetId,Long observedStartSequence,String nextAction) {}
    public record ApprovalPreview(Review review,String cutSha256) {}
    public static final class CommitUncertain extends SQLException {
        private CommitUncertain(Exception cause){super("TARGET_ADDITION_COMMIT_UNCERTAIN",cause);}
    }
    private record Cut(long epoch,String generation,long sequence,SourcePosition capture,boolean alreadyApplied,String localFile) {}

    /** Review validated configurations in a single metadata snapshot without reserving a cut or contacting a broker. */
    public static Review review(PipelineConfig before,PipelineConfig after) {
        return approvalPreview(before,after).review;
    }

    /** Returns a digest that the controller can bind to the reviewed candidate and current authorization. */
    public static ApprovalPreview approvalPreview(PipelineConfig before,PipelineConfig after) {
        String targetId=null;
        try {
            var addition=explicitAddition(before,after);
            targetId=addition.id;
            if(rabbitPrepared(addition))
                return new ApprovalPreview(rejectedReview(targetId,"TARGET_ADDITION_RABBIT_OPERATOR_REQUIRED"),null);
            if(addition.fixedKafkaAppend())
                return new ApprovalPreview(rejectedReview(targetId,"KAFKA_FIXED_TOPIC_STRICT_CLUSTER_REQUIRED"),null);
            String localFile=local(before)?LocalRedisTargetAddition.fileIdentity(before):null;
            try(var journal=new JdbcJournal(before.existingJournalSettings());var connection=journal.connect();
                var deadline=new RepairConnectionGuard(connection,30000)) {
                begin(connection,true,localFile);
                var cut=checkCut(journal,connection,before,after,addition,before.fingerprint(),after.fingerprint(),false,()->{},localFile);
                deadline.verify();
                connection.rollback();
                return new ApprovalPreview(reviewResult(targetId,cut),cut.alreadyApplied?null:cutSha256(cut));
            }
        }catch(SQLException failure){
            return new ApprovalPreview(databaseReviewFailure(targetId,failure.getSQLState()),null);
        }catch(Exception failure){
            return new ApprovalPreview(rejectedReview(targetId,failure.getMessage()),null);
        }
    }

    /** The owner read returns a cut digest; the control plane decides whether it can authorize an apply. */
    public static ApprovalPreview ownerReview(PipelineConfig before,PipelineConfig after,long deadlineNanos){
        return ownerReview(before,after,deadlineNanos,null);
    }

    public static ApprovalPreview ownerReview(PipelineConfig before,PipelineConfig after,long deadlineNanos,
                                               RabbitOfflineAppend.OwnerAuthority rabbitAuthority){
        String targetId=null;
        try{
            var addition=explicitAddition(before,after);
            targetId=addition.id;
            if(rabbitPrepared(addition)&&rabbitAuthority==null)
                return new ApprovalPreview(rejectedReview(targetId,"TARGET_ADDITION_RABBIT_OPERATOR_REQUIRED"),null);
            if(local(before))return new ApprovalPreview(rejectedReview(targetId,"TARGET_ADDITION_LOCAL_OWNER_UNSUPPORTED"),null);
            if(remainingMillis(deadlineNanos)<2000)return new ApprovalPreview(ownerReviewUnavailable(targetId),null);
            var settings=before.existingJournalSettings();
            var properties=new Properties();
            if(settings.username!=null)properties.setProperty("user",settings.username);
            if(settings.password!=null)properties.setProperty("password",settings.password);
            try(var connection=new org.postgresql.Driver().connect(boundedUrl(settings.url),properties)){
                if(connection==null)return new ApprovalPreview(ownerReviewUnavailable(targetId),null);
                long remaining=remainingMillis(deadlineNanos);
                if(remaining<1)return new ApprovalPreview(ownerReviewUnavailable(targetId),null);
                try(var guard=new RepairConnectionGuard(connection,remaining)){
                    begin(connection,true,remaining);
                    try(var journal=JdbcJournal.openForPostgresReview(settings,connection)){
                        var cut=checkCut(journal,connection,before,after,addition,before.fingerprint(),after.fingerprint(),false,()->{},null);
                        var rabbitSchemas=rabbitAuthority!=null&&!cut.alreadyApplied?journal.currentSchemas(connection):null;
                        if(rabbitAuthority!=null&&cut.alreadyApplied)verifyRabbitCursor(journal,connection,before,addition,cut);
                        guard.verify();
                        connection.rollback();
                        if(rabbitSchemas!=null){
                            try(var rabbit=RabbitOfflineAppend.open(rabbitAuthority.brokerTools(),before,addition,cut.generation,
                                    rabbitSchemas,deadlineNanos)){
                                return new ApprovalPreview(new Review(ReviewStatus.READY,"TARGET_ADDITION_RABBIT_ORIGIN_VERIFIED",
                                        targetId,cut.sequence,"Keep the original task stopped and keep the broker vhost isolated until apply completes."),
                                        rabbitApproval(cut,rabbitAuthority,rabbit.identityHash()));
                            }
                        }
                        if(!cut.alreadyApplied&&addition.product==TargetProduct.PULSAR&&!addition.messaging.pulsarDedicatedTopic)
                            return new ApprovalPreview(new Review(ReviewStatus.BLOCKED,"TARGET_ADDITION_PULSAR_ISOLATION_UNCONFIRMED",
                                    targetId,cut.sequence,"Ratis must reserve the same Pulsar topic across broker aliases before applying the addition."),null);
                        if(!cut.alreadyApplied&&JetStreamReservedRoutes.additionProfile(addition)){
                            String refused=JetStreamReservedRoutes.nativeVacancy(addition,deadlineNanos);
                            if(refused!=null)return new ApprovalPreview(new Review(ReviewStatus.BLOCKED,refused,
                                    targetId,cut.sequence,JetStreamReservedRoutes.action(refused)),null);
                        }
                        return new ApprovalPreview(reviewResult(targetId,cut),cut.alreadyApplied?null:cutSha256(cut));
                    }
                }
            }
        }catch(SQLException failure){
            return new ApprovalPreview(remainingMillis(deadlineNanos)<=0?ownerReviewUnavailable(targetId)
                    :databaseReviewFailure(targetId,failure.getSQLState()),null);
        }catch(Exception failure){
            return new ApprovalPreview(remainingMillis(deadlineNanos)<=0?ownerReviewUnavailable(targetId)
                    :rejectedReview(targetId,failure.getMessage()),null);
        }
    }

    private static String boundedUrl(String url){
        return url+(url.contains("?")?"&":"?")
                +"loginTimeout=1&connectTimeout=1&socketTimeout=1&cancelSignalTimeout=1&sslResponseTimeout=1000&gssResponseTimeout=1000";
    }

    private static long remainingMillis(long deadlineNanos){
        return TimeUnit.NANOSECONDS.toMillis(deadlineNanos-System.nanoTime());
    }

    private static Review ownerReviewUnavailable(String targetId){
        return blocked(targetId,"TARGET_ADDITION_OWNER_REVIEW_UNAVAILABLE",
                "The owner could not finish the PostgreSQL review within the read budget. Retry from the management console.");
    }

    private static Review reviewResult(String targetId,Cut cut){
        if(cut.alreadyApplied)
            return new Review(ReviewStatus.ALREADY_APPLIED,"TARGET_ADDITION_ALREADY_APPLIED",targetId,cut.sequence,
                    "Use the applied candidate configuration. Its recorded starting sequence is shown.");
        return new Review(ReviewStatus.READY,"TARGET_ADDITION_REVIEW_READY",targetId,cut.sequence,
                "Keep the worker stopped. The starting sequence is checked again before applying. The broker is checked when the target starts.");
    }

    public static Result apply(PipelineConfig before,PipelineConfig after)throws Exception{
        return apply(before,after,null,()->{},()->{},false,null,null);
    }

    public static Result applyPreparedRabbit(PipelineConfig before,PipelineConfig after,java.nio.file.Path brokerTools)throws Exception{
        return apply(before,after,null,()->{},()->{},false,Objects.requireNonNull(brokerTools),null);
    }

    /** Applies a reviewed cut; reconciliation of an already committed cut needs no second write authorization. */
    public static Result applyReviewed(PipelineConfig before,PipelineConfig after,String approvedCut,
                                       Runnable authorize,Runnable confirmOriginal)throws Exception{
        if(approvedCut==null||!approvedCut.matches("[a-f0-9]{64}"))
            throw new IllegalArgumentException("TARGET_ADDITION_APPROVAL_INVALID");
        return apply(before,after,approvedCut,authorize,confirmOriginal,false,null,null);
    }

    public static Result applyOwnerReviewed(PipelineConfig before,PipelineConfig after,String approvedCut,
                                            Runnable authorize,Runnable confirmOriginal)throws Exception{
        return applyOwnerReviewed(before,after,approvedCut,authorize,confirmOriginal,null);
    }

    public static Result applyOwnerReviewed(PipelineConfig before,PipelineConfig after,String approvedCut,
                                            Runnable authorize,Runnable confirmOriginal,
                                            RabbitOfflineAppend.OwnerAuthority rabbitAuthority)throws Exception{
        if(approvedCut==null||!approvedCut.matches("[a-f0-9]{64}"))
            throw new IllegalArgumentException("TARGET_ADDITION_APPROVAL_INVALID");
        return apply(before,after,approvedCut,authorize,confirmOriginal,true,
                rabbitAuthority==null?null:rabbitAuthority.brokerTools(),rabbitAuthority);
    }

    private static Result apply(PipelineConfig before,PipelineConfig after,String approvedCut,
                                Runnable authorize,Runnable confirmOriginal,boolean owner,java.nio.file.Path brokerTools,
                                RabbitOfflineAppend.OwnerAuthority rabbitAuthority)throws Exception{
        var addition=explicitAddition(before,after);
        if(rabbitPrepared(addition)!=(brokerTools!=null))
            throw new IllegalArgumentException("TARGET_ADDITION_RABBIT_OPERATOR_REQUIRED");
        if(rabbitPrepared(addition)&&(addition.messaging.rabbitOfflineOwnerNode!=null)!=(rabbitAuthority!=null))
            throw new IllegalArgumentException("RABBIT_OFFLINE_RATIS_OWNER_REQUIRED");
        if(owner&&(local(before)||!supportsOwnerApply(addition)))
            throw new IllegalArgumentException("TARGET_ADDITION_RATIS_PROFILE_UNSUPPORTED");
        if(!owner&&addition.fixedKafkaAppend())
            throw new IllegalArgumentException("KAFKA_FIXED_TOPIC_STRICT_CLUSTER_REQUIRED");
        var settings=before.existingJournalSettings();
        if(owner)settings.url=boundedUrl(settings.url);
        String localFile=local(before)?LocalRedisTargetAddition.fileIdentity(before):null;
        String previous=before.fingerprint(), candidate=after.fingerprint();
        boolean committing=false;
        try(var journal=new JdbcJournal(settings);var connection=journal.connect();
            var deadline=new RepairConnectionGuard(connection,owner&&rabbitAuthority==null?8000:30000)){
            if(localFile!=null)LocalRedisTargetAddition.begin(connection,false);
            else begin(connection,false,owner&&rabbitAuthority==null?4000:25000);
            var cut=checkCut(journal,connection,before,after,addition,previous,candidate,true,confirmOriginal,localFile);
            if(approvedCut!=null&&rabbitAuthority==null&&!approvedCut.equals(cutSha256(cut)))
                throw new IllegalStateException("TARGET_ADDITION_PREVIEW_STALE");
            if(cut.alreadyApplied){
                if(brokerTools!=null){
                    String identity=verifyRabbitCursor(journal,connection,before,addition,cut);
                    if(rabbitAuthority!=null&&!approvedCut.equals(rabbitApproval(cut,rabbitAuthority,identity)))
                        throw new IllegalStateException("TARGET_ADDITION_PREVIEW_STALE");
                }
                deadline.verify();
                connection.rollback();
                if(localFile!=null){
                    committing=true;
                    LocalRedisTargetAddition.syncCommitted(connection);
                }
                return new Result("TARGET_ADDITION_ALREADY_APPLIED",addition.id,cut.generation,cut.sequence,cut.capture);
            }

            long sequence=cut.sequence,epoch=cut.epoch;
            String generation=cut.generation;
            SourcePosition capture=cut.capture;
            if(rabbitAuthority!=null)authorize.run();
            try(var rabbit=brokerTools==null?null:RabbitOfflineAppend.open(brokerTools,before,addition,generation,
                    journal.currentSchemas(connection))){
            if(rabbitAuthority!=null&&!approvedCut.equals(rabbitApproval(cut,rabbitAuthority,rabbit.identityHash())))
                throw new IllegalStateException("TARGET_ADDITION_PREVIEW_STALE");
            authorize.run();
            if(addition.fixedKafkaAppend()){
                var readiness=KafkaFixedTopicReadiness.inspect(addition,addition.messaging.physicalTopic,
                        System.nanoTime()+TimeUnit.MILLISECONDS.toNanos(2400));
                if(!KafkaFixedTopicReadiness.OBSERVED.equals(readiness.code()))
                    throw new IllegalStateException(readiness.code());
            }
            if(owner&&JetStreamReservedRoutes.additionProfile(addition)){
                String refused=JetStreamReservedRoutes.nativeVacancy(addition,System.nanoTime()+TimeUnit.SECONDS.toNanos(1));
                if(refused!=null)throw new IllegalStateException(refused);
            }
            JdbcSubscriptionStart.introduced(journal,connection,addition.id,generation,previous,capture,sequence);
            int affected=JdbcJournal.execute(connection,"INSERT INTO "+journal.table("subscription")
                    +" (pipeline_id,subscription_id,acknowledged,run_state,error_generation) VALUES (?,?,?,'RUNNING',0)",
                    before.pipelineId,addition.id,sequence);
            if(affected!=1)throw new IllegalStateException("TARGET_ADDITION_SUBSCRIPTION_CHANGED");
            if(rabbit!=null){
                JdbcJournal.execute(connection,"INSERT INTO "+journal.table("publication_schema")
                        +" (pipeline_id,subscription_id,table_id,schema_version,payload_hash) VALUES (?,?,'_transport',0,?)",
                        before.pipelineId,addition.id,rabbit.identityHash());
                JdbcJournal.execute(connection,"INSERT INTO "+journal.table("publication_transport")
                        +" (pipeline_id,subscription_id,generation,payload) VALUES (?,?,?,?)",
                        before.pipelineId,addition.id,generation,rabbit.progress());
            }
            affected=JdbcJournal.execute(connection,"INSERT INTO "+journal.table("publication")
                    +" (pipeline_id,subscription_id,generation,epoch,stream_seq) VALUES (?,?,?,?,?)",
                    before.pipelineId,addition.id,generation,epoch,sequence);
            if(affected!=1)throw new IllegalStateException("TARGET_ADDITION_SUBSCRIPTION_CHANGED");
            if(localFile==null){
                for(var target:before.targets){
                    String job=Sql.pg(target.metadataSchema)+"."+Sql.pg(PostgresTargetObjectMigration.name("job"));
                    exactUpdate(connection,"UPDATE "+job+" SET fingerprint=? WHERE pipeline_id=? AND subscription_id=? AND generation=? AND fingerprint=?",
                            candidate,before.pipelineId,target.id,generation,previous);
                }
            }else{
                LocalRedisTargetAddition.checkStorage(journal,connection,before,localFile);
            }
            exactUpdate(connection,"UPDATE "+journal.table("job")+" SET fingerprint=?,owner=NULL,lease_until=0"
                    +" WHERE pipeline_id=? AND generation=? AND fingerprint=?",candidate,before.pipelineId,generation,previous);
            journal.verifyIdentity(connection,candidate,after.subscribers());
            if(rabbit!=null)rabbit.verifyStillExclusive();
            deadline.verify(1000);
            authorize.run();
            deadline.verify(1000);
            committing=true;
            connection.commit();
            if(localFile!=null)LocalRedisTargetAddition.syncCommitted(connection);
            return new Result("TARGET_ADDITION_APPLIED",addition.id,generation,sequence,capture);
            }
        }catch(Exception failure){
            if(committing)throw new CommitUncertain(failure);
            throw failure;
        }
    }

    private static String verifyRabbitCursor(JdbcJournal journal,Connection connection,PipelineConfig config,
                                           PipelineConfig.Target target,Cut cut)throws Exception{
        var saved=new JdbcPublicationStore(journal,target.id,null).offlineReceipt(connection,cut.generation);
        String expected="RABBIT_V1:0:"+Codec.sha256(RabbitOfflineOriginReview.expected(config.pipelineId,target.id,
                cut.generation,target.messaging.rabbitOfflineOrigin).body());
        RabbitReceiptStream.parseProgress(saved.progress());
        if(saved.identityHash()==null||!saved.identityHash().matches("[a-f0-9]{64}")
                ||saved.sequence()==cut.sequence&&!expected.equals(saved.progress())
                ||saved.sequence()>cut.sequence&&expected.equals(saved.progress()))
            throw new IllegalStateException("RABBIT_OFFLINE_ORIGIN_JOURNAL_CHANGED");
        return saved.identityHash();
    }

    private static String rabbitApproval(Cut cut,RabbitOfflineAppend.OwnerAuthority authority,String identity){
        return Codec.sha256(Codec.encode(Map.of("cut",cutSha256(cut),"ownerDirectory",authority.directoryBinding(),
                "nativeReceipt",identity)));
    }

    private static String cutSha256(Cut cut){
        if(cut.localFile!=null)return Codec.sha256(Codec.encode(Map.of("generation",cut.generation,"startSequence",cut.sequence,
                "startPosition",cut.capture,"localFile",cut.localFile)));
        return Codec.sha256(Codec.encode(Map.of("generation",cut.generation,"startSequence",cut.sequence,"startPosition",cut.capture)));
    }

    private static void begin(Connection connection,boolean review,String localFile)throws SQLException{
        if(localFile!=null)LocalRedisTargetAddition.begin(connection,review);
        else begin(connection,review,25000);
    }

    private static void begin(Connection connection,boolean review,long statementMillis)throws SQLException{
        if(!"PostgreSQL".equals(connection.getMetaData().getDatabaseProductName()))
            throw new IllegalArgumentException("TARGET_ADDITION_PROFILE_UNSUPPORTED");
        connection.setAutoCommit(false);
        try(var sql=connection.createStatement()){
            if(review)sql.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY");
            sql.execute("SET LOCAL lock_timeout='"+Math.min(5000,statementMillis)+"ms'");
            sql.execute("SET LOCAL statement_timeout='"+statementMillis+"ms'");
        }
    }

    private static Cut checkCut(JdbcJournal journal,Connection connection,PipelineConfig before,PipelineConfig after,
                                PipelineConfig.Target addition,String previous,String candidate,boolean lock,Runnable confirmOriginal,
                                String localFile)throws Exception{
        if(localFile!=null)LocalRedisTargetAddition.checkStorage(journal,connection,before,localFile);
        var state=lock?journal.locked(connection):journal.readJob(connection);
        String fingerprint=(String)state.get("fingerprint"),generation=(String)state.get("generation");
        long sequence=(long)state.get("next")-1,epoch=(long)state.get("epoch");
        if(candidate.equals(fingerprint)){
            journal.verifyIdentity(connection,candidate,after.subscribers());
            var start=JdbcSubscriptionStart.introduction(journal,connection,addition.id,generation,previous,sequence);
            requireCapture(before,start.position());
            verifyNewCursor(journal,connection,addition.id,generation,start.excludedThrough(),lock);
            return new Cut(epoch,generation,start.excludedThrough(),start.position(),true,localFile);
        }
        if(!previous.equals(fingerprint))throw new IllegalStateException("JOURNAL_IDENTITY_MISMATCH");
        confirmOriginal.run();
        if((int)state.get("format")!=3)throw new IllegalStateException("TARGET_ADDITION_JOURNAL_PROFILE_UNSUPPORTED");
        if(state.get("owner")!=null&&(localFile!=null||(long)state.get("lease")>journal.now(connection)))
            throw new IllegalStateException("TARGET_ADDITION_STOP_WORKER_REQUIRED");
        if(!("RUNNING".equals(state.get("state"))||"OPERATOR_PAUSED".equals(state.get("errorCode"))))
            throw new IllegalStateException("TARGET_ADDITION_HEALTHY_TASK_REQUIRED");
        if(localFile!=null&&(!"RUNNING".equals(state.get("state"))||state.get("errorCode")!=null))
            throw new IllegalStateException("TARGET_ADDITION_HEALTHY_TASK_REQUIRED");
        journal.verifyIdentity(connection,previous,before.subscribers());
        if((long)state.get("normalized")!=sequence)throw drainRequired();
        for(var subscription:journal.subscriptions(connection))
            if(subscription.acknowledged!=sequence||!"RUNNING".equals(subscription.state)||subscription.errorCode!=null)
                throw drainRequired();
        String captureJson=(String)state.get("captured");
        SourcePosition capture=captureJson==null?null:Codec.decode(captureJson,SourcePosition.class);
        requireCapture(before,capture);
        if(localFile!=null)LocalRedisTargetAddition.requireBoundedSchemas(journal,connection);
        List<TableSchema> tables=journal.currentSchemas(connection);
        if(tables.stream().noneMatch(addition::includes))throw new IllegalStateException("TARGET_ADDITION_SCOPE_EMPTY");
        Map<String,Journal.SnapshotState> snapshots=new HashMap<>();
        for(TableSchema table:tables){
            var snapshot=journal.snapshot(connection,"source",table.id,lock);
            if(snapshot==null||!"COMPLETE".equals(snapshot.state))throw drainRequired();
            if(!MysqlCdcSource.coversRetainedPosition(capture,snapshot.baseline))
                throw new IllegalStateException("TARGET_ADDITION_SNAPSHOT_AHEAD_OF_CUT");
            snapshots.put(table.id,snapshot);
        }
        if(localFile!=null){
            LocalRedisTargetAddition.verifyOriginal(journal,connection,before,addition,generation,epoch,sequence,capture,tables,snapshots);
            return new Cut(epoch,generation,sequence,capture,false,localFile);
        }
        for(var target:before.targets){
            PostgresTargetObjectMigration.requireCurrentLayout(connection,target.metadataSchema);
            PostgresTargetWriteWitness.requireReleasedForMigration(connection,target.metadataSchema);
            var routing=target.routing();
            routing.verify(tables);
            try(var sink=JdbcSink.reviewedMysqlDdl(before.targetSettings(target,generation),connection)){
                sink.requireTargetAdditionCut(connection,tables.stream().filter(routing::includes).toList(),snapshots,
                        sequence,epoch,lock);
            }
        }
        return new Cut(epoch,generation,sequence,capture,false,null);
    }

    private static Review rejectedReview(String targetId,String reason){
        String code=reason==null?"":reason;
        String action=switch(code){
            case "TARGET_ADDITION_RABBIT_OPERATOR_REQUIRED" ->
                    "Use the broker-host add-prepared-rabbit-target command with a prepared dedicated RabbitMQ vhost.";
            case "RABBIT_OFFLINE_BROKER_AUTHORITY_UNVERIFIED","RABBIT_OFFLINE_REVIEW_TIMED_OUT" ->
                    "Restore the original RabbitMQ members and wait for the receipt stream replicas to agree, then retry the review.";
            case "RABBIT_OFFLINE_BROKER_PROTOCOL_UNSUPPORTED","RABBIT_OFFLINE_BROKER_VERSION_UNSUPPORTED",
                    "RABBIT_OFFLINE_INTERNAL_AUTH_REQUIRED" ->
                    "Use the qualified RabbitMQ 4.3.8 broker topology with internal authentication and the documented listener protocols.";
            case "RABBIT_OFFLINE_WRITER_DRAIN_UNVERIFIED","RABBIT_OFFLINE_EXCLUSIVE_WRITER_REQUIRED",
                    "RABBIT_OFFLINE_DRAIN_LIMIT_REQUIRED","RABBIT_OFFLINE_WRITER_CONNECTION_LOST" ->
                    "Close other connections in the dedicated RabbitMQ vhost and check its publisher and vhost connection limits.";
            case "RABBIT_OFFLINE_VHOST_ACL_UNVERIFIED","RABBIT_OFFLINE_EXTRA_WRITER" ->
                    "Verify the permissions in the dedicated vhost on each broker. For three brokers, keep all configure and write permissions denied through acceptance.";
            case "RABBIT_OFFLINE_ORIGIN_HEAD_CHANGED","RABBIT_OFFLINE_ORIGIN_HISTORY_PRESENT",
                    "RABBIT_OFFLINE_ORIGIN_METADATA_CHANGED","RABBIT_OFFLINE_ORIGIN_RECORD_CHANGED",
                    "RABBIT_OFFLINE_PREEXISTING_BUSINESS_HISTORY" ->
                    "Verify the prepared receipt stream and business queues. Reconcile any unexpected history before adding the target.";
            case "KAFKA_FIXED_TOPIC_STRICT_CLUSTER_REQUIRED" ->
                    "Use the stopped-task append workflow in a Ratis authority enforcing physical Kafka routes.";
            case "TARGET_ADDITION_PROFILE_UNSUPPORTED","TARGET_ADDITION_JOURNAL_PROFILE_UNSUPPORTED" ->
                    "Use a supported stopped MySQL task with colocated PostgreSQL storage or private H2 storage and eligible Redis Streams targets.";
            case "TARGET_ADDITION_LOCAL_REDIS_PROFILE_UNSUPPORTED","TARGET_ADDITION_LOCAL_OWNER_UNSUPPORTED" ->
                    "For a local H2 journal, use the standalone profile with existing full-and-incremental Redis Streams targets and a new incremental Redis Stream.";
            case "TARGET_ADDITION_LOCAL_LAYOUT_REQUIRED" ->
                    "Start the original task with this release to prepare its H2 metadata, then drain and stop the worker before reviewing.";
            case "TARGET_ADDITION_LOCAL_FILE_UNVERIFIED" ->
                    "Use the existing private local journal directory and the same canonical path in both configurations.";
            case "TARGET_ADDITION_LOCAL_REDIS_NONZERO_CUT_REQUIRED" ->
                    "Let the existing Redis targets confirm at least one complete source transaction before stopping and reviewing again.";
            case "TARGET_ADDITION_LOCAL_REDIS_SCOPE_TOO_LARGE" ->
                    "Local Redis addition supports at most 128 captured source tables per task.";
            case "TARGET_ADDITION_LOCAL_REDIS_RECEIPT_CHANGED" ->
                    "Verify that each existing stream still owns and retains its latest committed event and original snapshot receipt.";
            case "TARGET_ADDITION_LOCAL_REDIS_DESTINATION_OCCUPIED" ->
                    "Choose a fresh Redis stream that has neither a business key nor a publication owner record.";
            case "TARGET_ADDITION_LOCAL_REDIS_UNAVAILABLE" ->
                    "Verify access to the direct Redis primary and its durable stream settings.";
            case "TARGET_ADDITION_COLOCATED_POSTGRESQL_REQUIRED" ->
                    "Place the journal and existing targets in the same PostgreSQL database using the same login.";
            case "TARGET_ADDITION_CONFIG_SCOPE_CHANGED" ->
                    "Create a candidate that keeps the original configuration and adds exactly one target.";
            case "TARGET_ADDITION_NEW_TARGET_UNSUPPORTED" ->
                    "Choose an incremental-only target with automatic creation and a supported offline publication profile.";
            case "TARGET_ADDITION_STOP_WORKER_REQUIRED" ->
                    "Stop the worker and wait for its lease to release before reviewing again.";
            case "TARGET_ADDITION_HEALTHY_TASK_REQUIRED" ->
                    "Resolve the task error and bring the existing task to a healthy state before stopping the worker.";
            case "TARGET_ADDITION_DRAIN_REQUIRED" ->
                    "Finish the source snapshot and let every existing target acknowledge pending changes, then stop the worker.";
            case "TARGET_ADDITION_SCOPE_EMPTY" ->
                    "Map at least one source table already captured by the task.";
            case "TARGET_ADDITION_SNAPSHOT_AHEAD_OF_CUT" ->
                    "Catch up the source capture to the completed snapshot and let existing targets acknowledge the cut.";
            case "TARGET_ADDITION_GAP_REQUIRES_PLAN" ->
                    "Review prior skipped transactions and reconcile the target before attempting to add another target.";
            case "JOURNAL_IDENTITY_MISMATCH","JOURNAL_NOT_INITIALIZED","SUBSCRIPTION_MIGRATION_REQUIRED" ->
                    "Check the original task configuration and select its existing journal.";
            case "TARGET_ADDITION_PROVENANCE_MISSING","TARGET_ADDITION_START_CHANGED" ->
                    "Review the existing target addition records before retrying the operation.";
            case "POSTGRES_TARGET_MIGRATION_RELEASE_TARGET_WRITER_REQUIRED" ->
                    "Release target-side writes through the writer handoff procedure before proceeding.";
            case "POSTGRES_TARGET_MIGRATION_REQUIRED","POSTGRES_JOURNAL_MIGRATION_REQUIRED",
                    "POSTGRES_JOURNAL_MIGRATION_NAME_COLLISION","JOURNAL_NAMESPACE_MIGRATION_REQUIRED","JOURNAL_OBJECT_NAMES_MIGRATION_REQUIRED" ->
                    "Upgrade the existing PostgreSQL metadata layout through the supported migration before reviewing again.";
            case "WRITER_ASSIGNMENT_TARGET_CHECKPOINT_CHANGED","WRITER_ASSIGNMENT_TARGET_SNAPSHOT_CHANGED",
                    "DESTINATION_ALREADY_OWNED","SINK_IDENTITY_MISMATCH","SINK_SCHEMA_NOT_PREPARED",
                    "SINK_SCHEMA_MIGRATION_REQUIRED","SINK_RECOVERY_METADATA_INCOMPLETE","SINK_SKIP_CHECKPOINT_INVALID",
                    "TARGET_PRIMARY_KEY_MISMATCH","TARGET_FOREIGN_KEYS_REQUIRE_PLAN","TARGET_TRIGGERS_REQUIRE_PLAN" ->
                    "Reconcile the existing target's saved checkpoint, ownership and table structure before retrying.";
            case "REPAIR_TIMED_OUT","REPAIR_INTERRUPTED" ->
                    "Retry the review after the database is available and idle.";
            default -> null;
        };
        return action==null
                ? blocked(targetId,"TARGET_ADDITION_REVIEW_FAILED","Check the existing journal and target metadata before retrying the review.")
                : blocked(targetId,code,action);
    }

    private static Review databaseReviewFailure(String targetId,String sqlState){
        if(sqlState!=null&&(sqlState.startsWith("08")||sqlState.startsWith("28")))
            return blocked(targetId,"TARGET_ADDITION_DATABASE_UNAVAILABLE","Check the PostgreSQL endpoint and login used by the existing task.");
        return switch(sqlState==null?"":sqlState){
            case "42501" -> blocked(targetId,"TARGET_ADDITION_READ_PERMISSION_REQUIRED","Grant the task login access to read the existing journal, target metadata and tables.");
            case "42P01","42703","3F000" -> blocked(targetId,"TARGET_ADDITION_METADATA_MISSING","Verify the existing journal and target schemas and complete any required metadata migration.");
            case "55P03","57014","40001" -> blocked(targetId,"TARGET_ADDITION_REVIEW_BUSY","Retry the review after the database is idle.");
            default -> rejectedReview(targetId,null);
        };
    }

    private static Review blocked(String targetId,String code,String action){
        return new Review(ReviewStatus.BLOCKED,code,targetId,null,action);
    }

    static PipelineConfig.Target explicitAddition(PipelineConfig before,PipelineConfig after){
        var storage=before.journal;
        boolean local=local(before);
        if(!"MYSQL".equals(before.effectiveSourceType())
                ||!local&&(!"EXTERNAL".equals(storage.mode)||storage.product!=TargetProduct.POSTGRESQL)
                ||storage.managedWriter||storage.writerAssignment!=null
                ||storage.splitStoreHandoff||storage.automaticFailover||storage.replicateLocalJournal
                ||before.targets.isEmpty()||before.mysqlStartGtidSet!=null||before.kafkaHistoryFromFirstSend)
            throw new IllegalArgumentException("TARGET_ADDITION_PROFILE_UNSUPPORTED");
        if(!local)for(var target:before.targets){
            if(target.product!=TargetProduct.POSTGRESQL
                    ||target.effectiveSyncMode()!=PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL
                    ||target.postgresExistingForeignKeys||target.tableRoutes.stream().anyMatch(TableRouting.Rule::sharded))
                throw new IllegalArgumentException("TARGET_ADDITION_PROFILE_UNSUPPORTED");
            if(!Objects.equals(storage.url,target.url)||!Objects.equals(storage.username,target.username))
                throw new IllegalArgumentException("TARGET_ADDITION_COLOCATED_POSTGRESQL_REQUIRED");
        }
        var ids=before.subscribers();
        if(after.targets.size()!=before.targets.size()+1)
            throw new IllegalArgumentException("TARGET_ADDITION_CONFIG_SCOPE_CHANGED");
        var added=after.targets.stream().filter(target->!ids.contains(target.id)).toList();
        if(added.size()!=1)throw new IllegalArgumentException("TARGET_ADDITION_CONFIG_SCOPE_CHANGED");
        var addition=added.getFirst();
        if(!supportsPublicationStart(addition))
            throw new IllegalArgumentException("TARGET_ADDITION_NEW_TARGET_UNSUPPORTED");
        ObjectNode candidate=Codec.JSON.valueToTree(after);
        ((ArrayNode)candidate.get("targets")).remove(after.targets.indexOf(addition));
        if(!candidate.equals(Codec.JSON.valueToTree(before)))throw new IllegalArgumentException("TARGET_ADDITION_CONFIG_SCOPE_CHANGED");
        if(local)LocalRedisTargetAddition.requireProfile(before,after,addition);
        return addition;
    }

    private static boolean local(PipelineConfig config){return "LOCAL".equals(config.journal.mode);}
    private static boolean rabbitPrepared(PipelineConfig.Target target){
        return target.product==TargetProduct.RABBITMQ&&target.messaging!=null&&target.messaging.rabbitOfflineOrigin!=null;
    }

    private static boolean supportsPublicationStart(PipelineConfig.Target target) {
        if(target.fixedKafkaAppend()||rabbitPrepared(target))return true;
        var messaging = target.messaging;
        if (target.effectiveSyncMode() != PipelineConfig.SyncMode.INCREMENTAL_ONLY || messaging == null
                || messaging.retainPublicationAttempts || !messaging.autoCreate) {
            return false;
        }
        return target.product == TargetProduct.REDIS_STREAMS || target.product == TargetProduct.ACTIVEMQ_ARTEMIS
                || target.product == TargetProduct.ACTIVEMQ_CLASSIC
                || target.product == TargetProduct.NATS_JETSTREAM
                || target.product == TargetProduct.PULSAR && messaging.replicas == 1
                || target.product == TargetProduct.ROCKETMQ && messaging.rocketmqControllerEndpoints == null
                || target.product == TargetProduct.KAFKA
                && messaging.physicalTopic == null && messaging.recoveryNotice == null;
    }

    public static boolean supportsOwnerApply(PipelineConfig.Target target) {
        return supportsPublicationStart(target) && (target.product == TargetProduct.REDIS_STREAMS
                || target.product == TargetProduct.ACTIVEMQ_ARTEMIS || target.product == TargetProduct.ACTIVEMQ_CLASSIC
                || target.product == TargetProduct.ROCKETMQ || target.fixedKafkaAppend()
                || target.product == TargetProduct.PULSAR && target.messaging.pulsarDedicatedTopic
                || JetStreamReservedRoutes.additionProfile(target)
                || rabbitPrepared(target)&&target.messaging.rabbitOfflineOwnerNode!=null);
    }

    private static void verifyNewCursor(JdbcJournal journal,Connection connection,String target,String generation,
                                        long start,boolean lock)throws SQLException{
        long acknowledged=journal.subscription(connection,target,lock).acknowledged;
        try(var query=connection.prepareStatement("SELECT stream_seq FROM "+journal.table("publication")
                +" WHERE pipeline_id=? AND subscription_id=? AND generation=?")){
            query.setString(1,journal.settings.pipelineId);
            query.setString(2,target);
            query.setString(3,generation);
            try(var rows=query.executeQuery()){
                if(acknowledged<start||!rows.next()||rows.getLong(1)<acknowledged)
                    throw new IllegalStateException("TARGET_ADDITION_START_CHANGED");
            }
        }
    }

    private static void requireCapture(PipelineConfig config,SourcePosition position){
        if(position==null||!config.source.clusterId.equals(position.getSourceId())
                ||!MysqlCdcSource.coversRetainedPosition(position,position))throw drainRequired();
    }

    private static IllegalStateException drainRequired(){return new IllegalStateException("TARGET_ADDITION_DRAIN_REQUIRED");}

    private static void exactUpdate(Connection connection,String sql,Object... values)throws SQLException{
        if(JdbcJournal.execute(connection,sql,values)!=1)throw new IllegalStateException("TARGET_ADDITION_RECEIPT_CHANGED");
    }
}
