import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.Main;
import io.github.rivomesh.MysqlCdcSource;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.PipelineSinks;
import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.Change;
import io.github.rivomesh.cdc.ClassicAdminClient;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.ConfirmedPublisher;
import io.github.rivomesh.cdc.FanoutDispatcher;
import io.github.rivomesh.cdc.JdbcJournal;
import io.github.rivomesh.cdc.JdbcSink;
import io.github.rivomesh.cdc.Journal;
import io.github.rivomesh.cdc.PublicationOwnership;
import io.github.rivomesh.cdc.MessageEvent;
import io.github.rivomesh.cdc.MessagePublishers;
import io.github.rivomesh.cdc.OfflineTargetAddition;
import io.github.rivomesh.cdc.OfflineTargetAddition.ReviewStatus;
import io.github.rivomesh.cdc.SinkAdapter;
import io.github.rivomesh.cdc.SnapshotDispatcher;
import io.github.rivomesh.cdc.SourceTransaction;
import io.github.rivomesh.cdc.SubscriberFailure;
import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.cdc.TargetProduct;
import io.github.rivomesh.classic.internal.jms.BytesMessage;
import io.github.rivomesh.classic.internal.jms.Session;
import io.github.rivomesh.platform.ConsoleServer;
import io.github.rivomesh.platform.ClusterConfig;
import io.github.rivomesh.platform.PlatformConfig;
import io.github.rivomesh.platform.TaskService;
import io.github.rivomesh.platform.TaskBackend;
import io.github.rivomesh.platform.TaskWorker;
import io.github.rivomesh.transport.artemis.ArtemisTransport;
import io.github.rivomesh.transport.classic.ClassicTransport;
import io.github.rivomesh.transport.rocketmq.RocketTransport;
import io.nats.client.Connection;
import io.nats.client.Nats;
import io.nats.client.Options;
import io.nats.client.api.DiscardPolicy;
import io.nats.client.api.RetentionPolicy;
import io.nats.client.api.StorageType;
import io.nats.client.api.StreamConfiguration;
import org.apache.activemq.artemis.api.core.SimpleString;
import org.apache.activemq.artemis.api.core.TransportConfiguration;
import org.apache.activemq.artemis.api.core.client.ActiveMQClient;
import org.apache.activemq.artemis.api.core.client.ClientSession;
import org.apache.activemq.artemis.core.remoting.impl.netty.NettyConnectorFactory;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.rocketmq.client.consumer.PullStatus;
import org.apache.rocketmq.client.impl.CommunicationMode;
import org.apache.rocketmq.client.impl.MQClientAPIImpl;
import org.apache.rocketmq.client.impl.consumer.PullResultExt;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.common.message.MessageDecoder;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.common.message.MessageQueue;
import org.apache.rocketmq.common.sysflag.PullSysFlag;
import org.apache.rocketmq.remoting.protocol.header.PullMessageRequestHeader;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.StreamEntryID;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.net.URI;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/** Use an empty PostgreSQL database and an unused destination in a disposable broker. */
class TargetAdditionNative {
    private static final String SOURCE = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
    private static final String GENERATION = "target-addition-native";

    public static void main(String[] arguments)throws Exception{
        require(arguments.length >= 4 && arguments.length <= 5,
                "Expected PostgreSQL URL and login, broker URL, destination, and an optional fixture mode");
        var mode = arguments.length == 5 ? arguments[4] : "redis";
        String messageProduct = switch (mode) {
            case "redis", "review", "managed", "ratis-review", "ratis-managed" -> "PROVIDED_LEGACY_MESSAGE";
            case "kafka", "ratis-kafka-gate", "ratis-kafka-fixed-readiness", "ratis-kafka-fixed-append" -> "KAFKA";
            case "artemis", "artemis-loss", "ratis-artemis-managed" -> "ACTIVEMQ_ARTEMIS";
            case "classic", "classic-loss", "classic-history", "ratis-classic-managed" -> "ACTIVEMQ_CLASSIC";
            case "nats", "nats-loss", "nats-history", "ratis-nats-isolation", "ratis-nats-managed" -> "PROVIDED_LEGACY_MESSAGE";
            case "pulsar", "pulsar-loss", "pulsar-history", "ratis-pulsar-isolation", "ratis-pulsar-managed" -> "PULSAR";
            case "rocket", "rocket-loss", "rocket-history", "ratis-rocket-managed" -> "ROCKETMQ";
            default -> throw new IllegalArgumentException("Unsupported fixture mode " + mode);
        };
        PipelineConfig before=config(arguments,null), after=config(arguments,messageProduct);
        if ("ratis-artemis-managed".equals(mode) || "ACTIVEMQ_CLASSIC".equals(messageProduct)) {
            try (var broker = new PersistentBroker(after.targets.getLast())) {
                broker.start();
                run(before, after, mode, broker);
            }
        } else {
            run(before, after, mode, null);
        }
    }

    private static void run(PipelineConfig before,PipelineConfig after,String mode,PersistentBroker broker)throws Exception{
        var original=before.targets.getFirst();
        var added=after.targets.getLast();
        var messageProduct=added.productId();
        boolean preview="review".equals(mode);
        boolean ratisNats="ratis-nats-managed".equals(mode);
        boolean ratisPulsar="ratis-pulsar-managed".equals(mode);
        boolean ratisManaged=ratisNats||ratisPulsar||Set.of("ratis-managed","ratis-artemis-managed","ratis-classic-managed","ratis-rocket-managed").contains(mode);
        boolean pulsarRestart="pulsar".equals(mode)||ratisPulsar;
        boolean rocketRestart="rocket".equals(mode)||"ratis-rocket-managed".equals(mode);
        String nativeBroker=ratisNats?"NATS":pulsarRestart?"PULSAR":rocketRestart?"ROCKET":null;
        boolean nativeRestart=nativeBroker!=null;
        boolean managed="managed".equals(mode)||ratisManaged;
        if(preview){
            requireReview(before,before,ReviewStatus.BLOCKED,"TARGET_ADDITION_CONFIG_SCOPE_CHANGED",null);
            requireReview(before,after,ReviewStatus.BLOCKED,"TARGET_ADDITION_METADATA_MISSING",null);
        }
        TableSchema table=table();
        String snapshotId, priorHash;
        try(var journal=new JdbcJournal(before.journalSettings());var sink=new JdbcSink(before.targetSettings(original,GENERATION))){
            journal.initialize(before.fingerprint(),GENERATION,before.subscribers());
            var lease=journal.claim("original-worker",30000);
            journal.saveSchema(lease,table);
            journal.baseline(lease,position(1));
            var snapshot=journal.beginSnapshot(lease,"source",table,position(1));
            journal.appendSnapshot(lease,snapshot,0,List.of(List.of(Cell.value("1"))));
            journal.finishSnapshot(lease,snapshot);
            snapshot=journal.snapshot("source",table.id);
            snapshotId=snapshot.snapshotId;
            while(!journal.seedIdentities(lease,table,snapshot)){}
            prepare(journal,lease,sink,table,snapshot);
            require(journal.append(lease,transaction(table,2))==1,"Historical sequence");
            refuses("TARGET_ADDITION_STOP_WORKER_REQUIRED",()->OfflineTargetAddition.apply(before,after));
            if(preview)requireReview(before,after,ReviewStatus.BLOCKED,"TARGET_ADDITION_STOP_WORKER_REQUIRED",null);
            journal.release(lease);
            refuses("TARGET_ADDITION_DRAIN_REQUIRED",()->OfflineTargetAddition.apply(before,after));
            if(preview)requireReview(before,after,ReviewStatus.BLOCKED,"TARGET_ADDITION_DRAIN_REQUIRED",null);
            lease=journal.claim("draining-worker",30000);
            require(dispatcher(journal,lease,sink,table,snapshot,null).drain(10)==1,"Drain original target");
            priorHash=sink.checkpoint().transactionHash;
            require(journal.collect(lease,10)==1,"Old history already reclaimed");
            journal.release(lease);
        }
        if(preview){
            checkReadOnlyReview(before,after);
            checkSkipReceiptCompatibility(before,after);
            checkConsoleReview(before,after);
        }
        if(Set.of("ratis-kafka-fixed-readiness","ratis-kafka-fixed-append").contains(mode)){
            boolean apply="ratis-kafka-fixed-append".equals(mode);
            checkFixedKafkaReadiness(before,after,table,apply);
            System.out.println(Codec.encode(Map.of("status","PASS","voters",3,"sourceCut",1,
                    "fixedClaimAcrossBrokerAlias",true,"nativeTopicReplacementBlocked",true,
                    "nonemptyAndPreviouslyUsedOffsetsRejected",true,"nativeAppendReceipt",apply)));
            return;
        }
        if(Set.of("ratis-review","ratis-kafka-gate","ratis-nats-isolation","ratis-pulsar-isolation").contains(mode)){
            if("KAFKA".equals(messageProduct))requireKafkaAliasedCluster(added);
            checkRatisReview(before,after);
            var result=new LinkedHashMap<String,Object>(Map.of("status","PASS","voters",3,"owner","a","remotePreviewEntry","b",
                    "concurrentReadEntry","c","observedStartSequence",1,"standaloneApprovalAbsent",true,
                    "clusterApplyRejected",true,"journalUnchanged",true));
            if("KAFKA".equals(messageProduct)){
                requireBrokerDestinationAbsent(added);
                result.put("kafkaAliasWithoutPhysicalIdentityRejected",true);
            }
            if(jetStream(added)){
                requireBrokerDestinationAbsent(added);
                result.put("stoppedTaskStreamAndSubjectCollisionsObservedAcrossAlias",true);
                result.put("noOverlapDoesNotAuthorizeApplication",true);
            }
            if("PULSAR".equals(messageProduct)){
                result.put("aliasIsolationUnconfirmed",true);
                result.put("nativeBrokerNotContacted",true);
            }
            System.out.println(Codec.encode(result));
            return;
        }

        try(var connection=JdbcConnections.open(PipelineConfig.driver(original.product),original.url,original.username,original.password);
            var sql=connection.createStatement()){
            sql.execute("ALTER TABLE profile_control.rm_sink_job ADD CONSTRAINT addition_fixture_reject CHECK (fingerprint='"+before.fingerprint()+"')");
            if(preview)requireReview(before,after,ReviewStatus.READY,"TARGET_ADDITION_REVIEW_READY",1L);
            try{
                OfflineTargetAddition.apply(before,after);
                throw new AssertionError("Faulted addition succeeded");
            }catch(SQLException expected){require("23514".equals(expected.getSQLState()),"Expected fingerprint write rejection");}
            try(var originalJournal=new JdbcJournal(before.existingJournalSettings())){
                originalJournal.verifyIdentity(before.fingerprint(),before.subscribers());
            }
            sql.execute("ALTER TABLE profile_control.rm_sink_job DROP CONSTRAINT addition_fixture_reject");
        }

        requireBrokerDestinationAbsent(added);
        if("ROCKETMQ".equals(messageProduct)){
            requireReview(before,after,ReviewStatus.READY,"TARGET_ADDITION_REVIEW_READY",1L);
            var ownerReview=OfflineTargetAddition.ownerReview(before,after,System.nanoTime()+TimeUnit.SECONDS.toNanos(5));
            require(ownerReview.review().status()==ReviewStatus.READY
                    &&ownerReview.cutSha256()!=null&&OfflineTargetAddition.supportsOwnerApply(added),
                    "RocketMQ owner review approves only the stopped journal cut");
        }
        PipelineConfig rival=null;
        if(managed){
            refuses("TARGET_ADDITION_PREVIEW_STALE",()->OfflineTargetAddition.applyReviewed(before,after,
                    "0".repeat(64),()->{},()->{}));
            if(ratisManaged)rival=checkRatisApplyRecovery(before,after);
            else checkConsoleApplyRecovery(before,after);
        }
        boolean classicCli="classic".equals(mode);
        if(classicCli) checkClassicAdditionCli(before,after);
        var cut=OfflineTargetAddition.apply(before,after);
        require((managed||classicCli?"TARGET_ADDITION_ALREADY_APPLIED":"TARGET_ADDITION_APPLIED").equals(cut.code())&&cut.startSequence()==1
                &&GENERATION.equals(cut.generation())&&position(2).equals(cut.startPosition()),"Initial addition cut");
        require("TARGET_ADDITION_ALREADY_APPLIED".equals(OfflineTargetAddition.apply(before,after).code()),"Retry at the original cut");
        if(preview){
            requireReview(before,after,ReviewStatus.ALREADY_APPLIED,"TARGET_ADDITION_ALREADY_APPLIED",1L);
            System.out.println(Codec.encode(Map.of("status","PASS","proposedSequence",1,"observedAppliedSequence",1,
                    "workerAndDrainBlockers",true,"noJournalMutation",true,"rowLocksNotRequired",true,"redactedCli",true,
                    "consoleReview",true,"boundedConsoleReview",true,"staleConsoleReviewRejected",true)));
            return;
        }
        requireBrokerDestinationAbsent(added);
        try(var journal=new JdbcJournal(after.existingJournalSettings());
            var sink=JdbcSink.existing(after.targetSettings(original,GENERATION))){
            journal.verifyIdentity(after.fingerprint(),after.subscribers());
            var lease=journal.claim("expanded-worker",30000);
            var snapshot=journal.snapshot("source",table.id);
            require(snapshotId.equals(snapshot.snapshotId)&&priorHash.equals(sink.checkpoint().transactionHash),"Original native receipt and snapshot");
            prepare(journal,lease,sink,table,snapshot);
            require(journal.subscriptionStarts(lease,null).equals(Map.of(added.id,position(2))),"Only the new target has the original cut");
            require(journal.append(lease,transaction(table,3))==2,"First post-cut transaction");
            require(dispatcher(journal,lease,sink,table,snapshot,null).drain(10)==1,"Original target moves while new target is delayed");
            require(journal.collect(lease,10)==0,"New target retains only its unread suffix");
            if ("nats-history".equals(mode)) {
                requireJetStreamHistoryRejected(after, added, journal, lease, table);
                journal.release(lease);
                System.out.println(Codec.encode(Map.of("start", cut, "previouslyUsedStreamRejected", true,
                        "finalSequence", 1)));
                return;
            }
            if ("classic-history".equals(mode)) {
                requireClassicHistoryRejected(after, added, journal, lease, table);
                journal.release(lease);
                System.out.println(Codec.encode(Map.of("start", cut, "previouslyUsedQueuePairRejected", true,
                        "finalSequence", 1)));
                return;
            }
            if ("pulsar-history".equals(mode)) {
                prepareOrdinaryPulsar(added,true);
                try(var messages=openMessages(after,added,journal,lease)){
                    messages.activate(lease.epoch);
                    refuses("PULSAR_OFFLINE_TOPIC_REQUIRES_PLAN",()->messages.prepare(lease.epoch,table));
                }
                setPulsarFixtureNonce(added);
                try(var messages=openMessages(after,added,journal,lease)){
                    messages.activate(lease.epoch);
                    refuses("PULSAR_OFFLINE_START_REQUIRES_EMPTY_TOPIC",()->messages.prepare(lease.epoch,table));
                }
                require(journal.subscriptions().stream().anyMatch(s->added.id.equals(s.id)&&s.acknowledged==1),
                        "An earlier Pulsar topic cannot move the introduced cut");
                journal.release(lease);
                System.out.println(Codec.encode(Map.of("start",cut,"existingTopicRefused",true,"finalSequence",1)));
                return;
            }
            if ("rocket-history".equals(mode)) {
                requireRocketHistoryRejected(after, added, journal, lease, table);
                journal.release(lease);
                System.out.println(Codec.encode(Map.of("start",cut,"usedTopicRefused",true,"ordinaryManifestRefused",true,"finalSequence",1)));
                return;
            }
            if (requiresNativeProgress(added)) {
                if(classicCli) {
                    var admin=classicAdmin(added);
                    var queue=classicQueue(added);
                    admin.create(queue);
                    require(admin.count(queue)==0&&!admin.exists(queue+".receipts"),
                            "An interrupted first queue creation leaves only an empty event queue");
                }
                String rocketManifest=rocketRestart?prepareRocketManifest(added):null;
                pinDestinationBeforeFirstMessage(after, added, journal, lease);
                if(rocketRestart)require(rocketManifest.equals(rocketRecords(added).getFirst().getUserProperty("rivomesh_offline_instance")),
                        "The introduced target reopens the first native manifest without replacing it");
                if (mode.endsWith("-loss")) {
                    deleteBrokerDestination(added);
                    try (var messages = openMessages(after, added, journal, lease)) {
                        messages.activate(lease.epoch);
                        refuses("MESSAGE_DESTINATION_MISSING_REBUILD_REQUIRED", () -> messages.prepare(lease.epoch, table));
                    }
                    if("ACTIVEMQ_CLASSIC".equals(messageProduct)) {
                        var admin=classicAdmin(added);
                        require(admin.exists(classicQueue(added))&&!admin.exists(classicQueue(added)+".receipts"),
                                "The missing receipt queue was not silently recreated");
                        requireClassicReplacementRejected(after, added, journal, lease, table);
                    } else requireBrokerDestinationAbsent(added);
                    if (jetStream(added)) {
                        requireJetStreamReplacementRejected(after, added, journal, lease, table);
                    }
                    if("PULSAR".equals(messageProduct)){
                        prepareOrdinaryPulsar(added,false);
                        setPulsarFixtureNonce(added);
                        try(var messages=openMessages(after,added,journal,lease)){
                            messages.activate(lease.epoch);
                            refuses("BROKER_IDENTITY_CHANGED",()->messages.prepare(lease.epoch,table));
                        }
                        require(pulsarMessageIds(added).isEmpty(),"Same-name Pulsar replacement receives no events");
                    }
                    if("ROCKETMQ".equals(messageProduct)){
                        prepareRocketManifest(added);
                        try(var messages=openMessages(after,added,journal,lease)){
                            messages.activate(lease.epoch);
                            refuses("BROKER_IDENTITY_CHANGED",()->messages.prepare(lease.epoch,table));
                        }
                        require(rocketMessageIds(added).isEmpty(),"Same-name RocketMQ replacement receives no events");
                    }
                    require(journal.subscriptions().stream().anyMatch(s -> added.id.equals(s.id) && s.acknowledged == 1),
                            "A missing first destination cannot move the subscription cut");
                    journal.release(lease);
                    var summary = new LinkedHashMap<String, Object>(Map.of("start", cut, "missingDestinationRejected", true,
                            "destinationRecreated", false, "finalSequence", 1));
                    if (jetStream(added) || "ACTIVEMQ_CLASSIC".equals(messageProduct)
                            || "PULSAR".equals(messageProduct) || "ROCKETMQ".equals(messageProduct))
                        summary.put("matchingReplacementRejected", true);
                    System.out.println(Codec.encode(summary));
                    return;
                }
            }
            try(var messages=openMessages(after,added,journal,lease)){
                require(messages.checkpoint().sequence==1&&messages.checkpoint().transactionId==null,"Start without an inherited broker receipt");
                prepareMessages(lease,messages,table);
                if(ratisPulsar)verifyExclusivePulsarProducer(added);
                require(dispatcher(journal,lease,messages,table,snapshot,cut.startPosition()).drain(10)==1,"New target reads retained suffix");
            }
            require(journal.collect(lease,10)==1,"Suffix reclaimed after both subscriptions acknowledge");
            journal.release(lease);
        }
        require(messageIds(added).equals(List.of("SCHEMA", "BEGIN:"+SOURCE+":3", "ROW:"+SOURCE+":3",
                "COMMIT:"+SOURCE+":3")),"Only the post-cut commit reached the broker");

        String firstNativeReceipt=null;
        long stoppedBrokerPid=0;
        if(broker!=null){
            if(rival!=null)checkBrokerAliasIsolation(added,rival);
            firstNativeReceipt=nativeReceipt(after,added);
            stoppedBrokerPid=broker.stop();
        }
        if(nativeRestart){
            if(rocketRestart&&rival!=null)checkRocketAliasIsolation(added,rival);
            if(ratisPulsar)checkPulsarAliasIsolation(added,rival);
            firstNativeReceipt=nativeReceipt(after,added);
            nativeRestartStage(nativeBroker, "stop");
        }
        try(var journal=new JdbcJournal(after.existingJournalSettings());
            var sink=JdbcSink.existing(after.targetSettings(original,GENERATION))){
            var lease=journal.claim("restarted-worker",nativeRestart?120000:30000);
            var snapshot=journal.snapshot("source",table.id);
            require(snapshotId.equals(snapshot.snapshotId),"Original snapshot survives restart");
            var start=journal.subscriptionStarts(lease,null).get(added.id);
            require(start.equals(cut.startPosition()),"Durable new start survives restart");
            prepare(journal,lease,sink,table,snapshot);
            require(journal.append(lease,transaction(table,4))==3,"Restart transaction sequence");
            if(broker!=null){
                require(!broker.online()&&journal.collect(lease,10)==0,
                        "The journal retains the transaction appended while the broker is unavailable");
                broker.start();
                require(broker.pid()!=stoppedBrokerPid,"A fresh broker process opened the persisted instance");
                require(firstNativeReceipt.equals(nativeReceipt(after,added))&&messageIds(added).equals(List.of(
                        "SCHEMA","BEGIN:"+SOURCE+":3","ROW:"+SOURCE+":3","COMMIT:"+SOURCE+":3")),
                        "Journal receipt and confirmed broker records survived the broker process crash");
            }
            if(nativeRestart){
                require(journal.collect(lease,10)==0,"Backlog appended while the broker is stopped remains retained");
                nativeRestartStage(nativeBroker, "start");
                require(firstNativeReceipt.equals(nativeReceipt(after,added))&&messageIds(added).equals(List.of(
                        "SCHEMA","BEGIN:"+SOURCE+":3","ROW:"+SOURCE+":3","COMMIT:"+SOURCE+":3")),
                        "Journal receipt and confirmed records survived broker restart");
            }
            try(var messages=openMessages(after,added,journal,lease)){
                prepareMessages(lease,messages,table);
                require(dispatcher(journal,lease,messages,table,snapshot,start).drain(10)==1,"Broker target restarts from actual native receipt");
            }
            require(dispatcher(journal,lease,sink,table,snapshot,null).drain(10)==1,"Original target resumes independently");
            require(journal.subscriptions().stream().allMatch(s->s.acknowledged==3),"Both cuts advanced");
            journal.release(lease);
        }
        require(messageIds(added).equals(List.of("SCHEMA", "BEGIN:"+SOURCE+":3", "ROW:"+SOURCE+":3",
                "COMMIT:"+SOURCE+":3", "BEGIN:"+SOURCE+":4", "ROW:"+SOURCE+":4", "COMMIT:"+SOURCE+":4")),
                "No historical transaction, snapshot row or duplicate schema");
        require(OfflineTargetAddition.apply(before,after).startSequence()==1,"Retry after progress returns original start");
        if(broker!=null||nativeRestart)require(!firstNativeReceipt.equals(nativeReceipt(after,added)),
                "Dispatch after broker restart advanced the durable transport receipt");
        if (requiresNativeProgress(added)) rejectLostNativeProgress(after, added, table);
        var summary=new LinkedHashMap<String,Object>(Map.of("start",cut,"finalSequence",3,"originalSnapshot",snapshotId,
                "oldReceipt",priorHash,"REDIS_STREAMS".equals(added.productId())?"redisEvents":mode+"Events",messageIds(added).size(),
                "controllerCommitGapRecovered",managed,"ratisManaged",ratisManaged));
        if(broker!=null||nativeRestart){
            summary.put("brokerProcessRestartWithBacklog",true);
            summary.put("nativeReceiptPreservedAndAdvanced",true);
            if(rival!=null)summary.put("aliasedSamePrefixQueuesIsolated",true);
            summary.put("missingNativeReceiptRejected",true);
        }
        if("ratis-classic-managed".equals(mode)){
            summary.put("competingSignedCandidateBlocked",true);
            summary.put("duplicateTaskPlacementRejected",true);
            summary.put("classicEventAndReceiptQueuesIsolated",true);
        }
        if(classicCli){
            summary.put("publicCliAppliedAtConfirmedCut",true);
            summary.put("emptyPartialQueueCreationRecovered",true);
        }
        if(rocketRestart)summary.put("partialNativeManifestRecovered",true);
        if(ratisNats){
            summary.put("authoritativeStoppedStreamAndSubjectClaims",true);
            summary.put("stagedAndSettledStreamAndSubjectClaims",true);
            summary.put("externalNativeWildcardAndNameRejected",true);
            summary.put("nativeVacancyRecheckedAtApply",true);
            summary.put("reservedRouteGenericUpdateRejected",true);
        }
        if("ratis-rocket-managed".equals(mode)){
            summary.put("distinctGenerationBoundTopicsThroughAliases",true);
            summary.put("competingSignedCandidateBlocked",true);
            summary.put("duplicateTaskPlacementRejected",true);
            summary.put("viewerDenied",true);
        }
        if(ratisPulsar){
            summary.put("generatedTopicsIsolatedAcrossAdminAliases",true);
            summary.put("ordinaryReservedTopicRejected",true);
            summary.put("nativeExclusiveProducerRefusedRival",true);
            summary.put("competingSignedCandidateBlocked",true);
            summary.put("duplicateTaskPlacementRejected",true);
        }
        System.out.println(Codec.encode(summary));
    }

    private static void checkReadOnlyReview(PipelineConfig before,PipelineConfig after)throws Exception{
        var target=before.targets.getFirst();
        try(var connection=JdbcConnections.open(PipelineConfig.driver(target.product),target.url,target.username,target.password);
            var statement=connection.createStatement()){
            connection.setAutoCommit(false);
            String contents=reviewedMetadata(statement);
            try(var journalLock=statement.executeQuery("SELECT pipeline_id FROM sync_log.rm_job FOR UPDATE")){
                require(journalLock.next(),"Fixture holds the journal row lock");
            }
            try(var targetLock=statement.executeQuery("SELECT pipeline_id FROM profile_control.rm_sink_job FOR UPDATE")){
                require(targetLock.next(),"Fixture holds the target receipt lock");
            }
            try(var snapshotLock=statement.executeQuery("SELECT table_id FROM profile_control.rm_sink_table FOR UPDATE")){
                require(snapshotLock.next(),"Fixture holds the target snapshot receipt lock");
            }
            requireReview(before,after,ReviewStatus.READY,"TARGET_ADDITION_REVIEW_READY",1L);
            checkReviewCli(before,after);
            require(contents.equals(reviewedMetadata(statement)),"Review did not change metadata or create subscription-start state");
            connection.rollback();
        }
        try(var journal=new JdbcJournal(before.existingJournalSettings())){
            var lease=journal.claim("worker-started-since-review",30000);
            refuses("TARGET_ADDITION_STOP_WORKER_REQUIRED",()->OfflineTargetAddition.apply(before,after));
            journal.release(lease);
        }
    }

    private static void checkSkipReceiptCompatibility(PipelineConfig before, PipelineConfig after) throws Exception {
        var target = before.targets.getFirst();
        try (var connection = JdbcConnections.open(PipelineConfig.driver(target.product),target.url,target.username,target.password);
             var sql = connection.createStatement()) {
            String job = "profile_control.rm_sink_job";
            requireReview(before,after,ReviewStatus.READY,"TARGET_ADDITION_REVIEW_READY",1L);
            sql.execute("ALTER TABLE " + job + " ADD COLUMN skip_operation VARCHAR(128)");
            requireReview(before,after,ReviewStatus.BLOCKED,"SINK_RECOVERY_METADATA_INCOMPLETE",null);
            sql.execute("ALTER TABLE " + job + " ADD COLUMN skip_hash VARCHAR(64)");
            sql.executeUpdate("UPDATE " + job + " SET skip_operation='fixture_skip',skip_hash='" + "a".repeat(64) + "'");
            requireReview(before,after,ReviewStatus.BLOCKED,"TARGET_ADDITION_GAP_REQUIRES_PLAN",null);
            sql.execute("ALTER TABLE " + job + " DROP COLUMN skip_operation, DROP COLUMN skip_hash");
        }
    }

    private static String reviewedMetadata(java.sql.Statement statement)throws Exception{
        try(var snapshot=statement.executeQuery("""
                SELECT json_build_array(
                    (SELECT json_agg(j ORDER BY pipeline_id) FROM sync_log.rm_job j),
                    (SELECT json_agg(s ORDER BY subscription_id) FROM sync_log.rm_subscription s),
                    (SELECT json_agg(p ORDER BY subscription_id) FROM sync_log.rm_publication p),
                    (SELECT json_agg(t ORDER BY subscription_id) FROM profile_control.rm_sink_job t),
                    to_regclass('sync_log.rm_subscription_start') IS NULL)
                """)){
            require(snapshot.next(),"Existing metadata is visible");
            return snapshot.getString(1);
        }
    }

    private static void checkReviewCli(PipelineConfig before,PipelineConfig after)throws Exception{
        var original=Files.createTempFile("rivomesh-target-review-original-", ".yml");
        var candidate=Files.createTempFile("rivomesh-target-review-candidate-", ".yml");
        String sentinel="review-fixture-secret-never-display";
        try{
            var originalJson=Codec.JSON.valueToTree(before);
            var candidateJson=Codec.JSON.valueToTree(after);
            ((com.fasterxml.jackson.databind.node.ObjectNode)originalJson.get("source")).put("password",sentinel);
            ((com.fasterxml.jackson.databind.node.ObjectNode)candidateJson.get("source")).put("password",sentinel);
            Files.writeString(original,Codec.encode(originalJson));
            Files.writeString(candidate,Codec.encode(candidateJson));
            String output=runReviewCli(original,candidate);
            var report=Codec.JSON.readTree(output);
            require("READY".equals(report.path("status").asText())&&report.path("observedStartSequence").asLong()==1,
                    "Normal CLI reports only the proposed observed sequence");
            require(!output.contains(sentinel)&&!output.contains(before.journal.url)&&!output.contains(SOURCE)
                    &&!output.contains("position"),"CLI does not expose secrets, endpoints or the source position");
            Files.writeString(candidate,"[ "+sentinel);
            output=runReviewCli(original,candidate);
            require("TARGET_ADDITION_REVIEW_CONFIG_INVALID".equals(Codec.JSON.readTree(output).path("code").asText())
                    &&!output.contains(sentinel),"CLI redacts malformed configuration details");
        }finally{
            Files.deleteIfExists(candidate);
            Files.deleteIfExists(original);
        }
    }

    private static void checkConsoleReview(PipelineConfig before,PipelineConfig after)throws Exception{
        var directory=Files.createTempDirectory("rivomesh-target-review-console-");
        var platform=new PlatformConfig();
        platform.port=0;
        platform.pollMillis=60000;
        platform.tasksDirectory=Files.createDirectory(directory.resolve("tasks")).toString();
        platform.dataDirectory=directory.resolve("data").toString();
        platform.authToken="isolated-console-review-fixture-admin";
        var viewer=new PlatformConfig.User();
        viewer.id="fixture-viewer";
        viewer.token="isolated-console-review-fixture-viewer";
        platform.users.add(viewer);
        String secret="already-saved-never-return-in-preview";
        var base=(com.fasterxml.jackson.databind.node.ObjectNode)Codec.JSON.valueToTree(before);
        ((com.fasterxml.jackson.databind.node.ObjectNode)base.get("source")).put("password",secret);
        Files.writeString(directory.resolve("tasks/fixture.yml"),Codec.encode(base));
        try(var service=new TaskService(platform);var server=new ConsoleServer(platform,service);
            var http=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build()){
            server.start();
            String configuration="http://127.0.0.1:"+server.port()+"/api/tasks/"+before.pipelineId+"/configuration";
            var current=http.send(consoleRequest(configuration,platform.authToken,"GET",null,null),HttpResponse.BodyHandlers.ofString());
            require(current.statusCode()==200&&!current.body().contains(secret),"Console returns masked existing configuration");
            var stored=Codec.JSON.readTree(current.body());
            var original=(com.fasterxml.jackson.databind.node.ObjectNode)stored.get("config");
            var candidate=original.deepCopy();
            ((com.fasterxml.jackson.databind.node.ArrayNode)candidate.get("targets")).add(Codec.JSON.valueToTree(after.targets.getLast()));
            String revision=stored.path("revision").asText();
            var input=Map.of("config",candidate,"expectedRevision",revision);
            var denied=http.send(consoleRequest(configuration+"/validate",viewer.token,"POST",input,null),HttpResponse.BodyHandlers.ofString());
            require(denied.statusCode()==403,"Viewer cannot review target addition");
            var reviewRequest=consoleRequest(configuration+"/validate",platform.authToken,"POST",input,null);
            var ready=http.send(reviewRequest,HttpResponse.BodyHandlers.ofString());
            require(ready.statusCode()==200&&!ready.body().contains(secret)&&!ready.body().contains(before.journal.url)
                    &&!ready.body().contains(SOURCE),"Console preview body is redacted");
            var response=Codec.JSON.readTree(ready.body());
            require(response.path("migrationRequired").asBoolean()
                    &&"READY".equals(response.path("targetAdditionReview").path("status").asText())
                    &&"1".equals(response.path("targetAdditionReview").path("observedStartSequence").asText()),
                    "Console preview returns the observed cut and still requires migration, got "+response);
            var refused=http.send(consoleRequest(configuration,platform.authToken,"PUT",input,"fixture_reject_addition"),
                    HttpResponse.BodyHandlers.ofString());
            require(refused.statusCode()==409&&refused.body().contains("CONFIG_MIGRATION_REQUIRED"),
                    "A passing review cannot apply configuration changes");

            var target=before.targets.getFirst();
            try(var connection=JdbcConnections.open(PipelineConfig.driver(target.product),target.url,target.username,target.password);
                var sql=connection.createStatement()){
                connection.setAutoCommit(false);
                sql.execute("LOCK TABLE sync_log.rm_job IN ACCESS EXCLUSIVE MODE");
                var pending=http.sendAsync(reviewRequest,HttpResponse.BodyHandlers.ofString());
                waitForConsoleJournalRead(sql);
                var busy=http.send(reviewRequest,HttpResponse.BodyHandlers.ofString());
                require(busy.statusCode()==200&&busy.body().contains("TARGET_ADDITION_REVIEW_BUSY"),
                        "Only one target addition can review the database at a time");
                original.put("chunkSize",57);
                var applied=http.send(consoleRequest(configuration,platform.authToken,"PUT",Map.of("config",original,"expectedRevision",revision),
                        "fixture_move_console_revision"),HttpResponse.BodyHandlers.ofString());
                require(applied.statusCode()==200,"Routine configuration changes proceed while the review database read waits");
                connection.rollback();
                var stale=pending.get(4,TimeUnit.SECONDS);
                require(stale.statusCode()==409&&stale.body().contains("REVISION_CHANGED")&&!stale.body().contains("TARGET_ADDITION_REVIEW_READY"),
                        "A review cannot be returned for a configuration revision that changed during the read");
            }
        }finally{
            try(var files=Files.walk(directory)){
                for(var path:files.sorted(java.util.Comparator.reverseOrder()).toList())Files.deleteIfExists(path);
            }
        }
    }

    private static void checkConsoleApplyRecovery(PipelineConfig before,PipelineConfig after)throws Exception{
        var directory=Files.createTempDirectory("rivomesh-target-apply-console-");
        var platform=new PlatformConfig();
        platform.port=0;
        platform.pollMillis=100;
        platform.tasksDirectory=Files.createDirectory(directory.resolve("tasks")).toString();
        platform.dataDirectory=directory.resolve("data").toString();
        platform.authToken="isolated-console-apply-fixture-admin";
        var viewer=new PlatformConfig.User();
        viewer.id="fixture-viewer";
        viewer.token="isolated-console-apply-fixture-viewer";
        platform.users.add(viewer);
        Files.writeString(directory.resolve("tasks/fixture.yml"),Codec.encode(before));
        var registry=directory.resolve("data/controller.json");
        var interrupted=directory.resolve("pending-controller.json");
        String taskPath="/api/tasks/"+before.pipelineId;
        String path=taskPath+"/configuration";
        String requestId="fixture_apply_target";
        LinkedHashMap<String,Object> request;
        try(var http=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build()){
            try(var service=new TaskService(platform);var server=new ConsoleServer(platform,service)){
                server.start();
                String endpoint="http://127.0.0.1:"+server.port();
                var current=consoleJson(http,endpoint+path,platform.authToken,"GET",null,null,200);
                var candidate=((com.fasterxml.jackson.databind.node.ObjectNode)current.get("config")).deepCopy();
                ((com.fasterxml.jackson.databind.node.ArrayNode)candidate.get("targets")).add(Codec.JSON.valueToTree(after.targets.getLast()));
                String revision=current.path("revision").asText();
                request=new LinkedHashMap<>(Map.of("config",candidate,"expectedRevision",revision));
                var review=consoleJson(http,endpoint+path+"/validate",platform.authToken,"POST",request,null,200).path("targetAdditionReview");
                require("READY".equals(review.path("status").asText())&&"1".equals(review.path("observedStartSequence").asText()),
                        "Managed addition requires a successfully reviewed cut");
                request.put("approval",review.path("approval").asText());
                request.put("confirmOffline",false);
                require("TARGET_ADDITION_CONFIRM_OFFLINE_REQUIRED".equals(consoleJson(http,endpoint+path+"/target-addition",
                        platform.authToken,"POST",request,requestId,409).path("code").asText()),"Offline confirmation required");
                request.put("confirmOffline",true);
                consoleJson(http,endpoint+path+"/target-addition",viewer.token,"POST",request,requestId,403);
                candidate.put("chunkSize",31);
                require("TARGET_ADDITION_APPROVAL_INVALID".equals(consoleJson(http,endpoint+path+"/target-addition",
                        platform.authToken,"POST",request,requestId,409).path("code").asText()),"Approval rejects edited candidate");
                // Use the approved object order as well as its values.
                var restored=((com.fasterxml.jackson.databind.node.ObjectNode)current.get("config")).deepCopy();
                ((com.fasterxml.jackson.databind.node.ArrayNode)restored.get("targets")).add(Codec.JSON.valueToTree(after.targets.getLast()));
                request.put("config",restored);
                var oldTarget=before.targets.getFirst();
                try(var connection=JdbcConnections.open(PipelineConfig.driver(oldTarget.product),oldTarget.url,oldTarget.username,oldTarget.password);
                    var sql=connection.createStatement()){
                    connection.setAutoCommit(false);
                    sql.execute("LOCK TABLE sync_log.rm_job IN ACCESS EXCLUSIVE MODE");
                    var staged=consoleJson(http,endpoint+path+"/target-addition",platform.authToken,"POST",request,requestId,202);
                    String queuedRevision=staged.path("revision").asText();
                    require("PENDING".equals(staged.path("operations").get(0).path("status").asText()),
                            "Controller persists a pending operation before the database updates");
                    require("OPERATION_PENDING".equals(consoleJson(http,endpoint+taskPath+"/actions",platform.authToken,"POST",
                            Map.of("action","START","expectedRevision",queuedRevision),"fixture_competing_start",409).path("code").asText()),
                            "Pending addition blocks competing START");
                    var competing=(com.fasterxml.jackson.databind.node.ObjectNode)Codec.JSON.valueToTree(before);
                    competing.put("pipelineId","competing-destination");
                    ((com.fasterxml.jackson.databind.node.ObjectNode)competing.get("source")).put("serverId",before.source.serverId+1);
                    ((com.fasterxml.jackson.databind.node.ArrayNode)competing.get("targets")).removeAll()
                            .add(Codec.JSON.valueToTree(after.targets.getLast()));
                    require("DESTINATION_OVERLAP".equals(consoleJson(http,endpoint+"/api/tasks",platform.authToken,"POST",
                            Map.of("config",competing),"fixture_competing_destination",409).path("code").asText()),
                            "Pending addition reserves its destination against another task");
                    var saved=Codec.JSON.readTree(Files.readString(registry));
                    var pending=saved.path("tasks").path(before.pipelineId).path("operations").get(0);
                    require(saved.path("requests").has(requestId)&&pending.path("targetAddition").hasNonNull("version"),
                            "Pending command and immutable candidate version are durable");
                    Files.move(registry,interrupted);
                    Files.createDirectory(registry);
                    connection.rollback();
                    waitForFingerprint(sql,after.fingerprint());
                    var stillOriginal=consoleJson(http,endpoint+path,platform.authToken,"GET",null,null,200);
                    require(stillOriginal.path("config").path("targets").size()==1,
                            "Confirmed an interval after PostgreSQL committed and before candidate publication");
                }
            }
            Files.delete(registry);
            Files.move(interrupted,registry);
            try(var service=new TaskService(platform);var server=new ConsoleServer(platform,service)){
                server.start();
                String endpoint="http://127.0.0.1:"+server.port();
                long until=System.nanoTime()+TimeUnit.SECONDS.toNanos(10);
                com.fasterxml.jackson.databind.JsonNode task,operation;
                do{
                    task=consoleJson(http,endpoint+taskPath,platform.authToken,"GET",null,null,200);
                    operation=task.path("operations").get(0);
                    if("SUCCEEDED".equals(operation.path("status").asText()))break;
                    Thread.sleep(40);
                }while(System.nanoTime()<until);
                require("SUCCEEDED".equals(operation.path("status").asText())
                        &&"TARGET_ADDITION_ALREADY_APPLIED".equals(operation.path("code").asText())
                        &&"1".equals(operation.path("result").path("startSequence").asText())
                        &&"STOPPED".equals(task.path("desired").asText()),"Restart reconciled the original committed cut, got "+task);
                var published=consoleJson(http,endpoint+path,platform.authToken,"GET",null,null,200);
                require(published.path("config").path("targets").size()==2,"Candidate became the active configuration on restart");
                var replay=consoleJson(http,endpoint+path+"/target-addition",platform.authToken,"POST",request,requestId,202);
                require(replay.path("operations").size()==1&&replay.path("revision").equals(published.path("revision")),
                        "Retrying the same request after restart did not stage another operation");
            }
        }finally{
            try(var files=Files.walk(directory)){
                for(var pathToDelete:files.sorted(java.util.Comparator.reverseOrder()).toList())Files.deleteIfExists(pathToDelete);
            }
        }
    }

    private static List<PlatformConfig> ratisFixturePlatforms(java.nio.file.Path root,String clusterId)throws Exception{
        InetAddress loopback=InetAddress.getByName("127.0.0.1");
        Map<String,Integer> peers;
        try(var a=new ServerSocket(0,10,loopback);var b=new ServerSocket(0,10,loopback);var c=new ServerSocket(0,10,loopback)){
            peers=Map.of("a",a.getLocalPort(),"b",b.getLocalPort(),"c",c.getLocalPort());
        }
        var configs=new ArrayList<PlatformConfig>();
        for(String id:List.of("a","b","c")){
            var platform=new PlatformConfig();
            platform.port=0;
            platform.pollMillis=1000;
            platform.tasksDirectory=Files.createDirectories(root.resolve(id).resolve("tasks")).toString();
            platform.dataDirectory=root.resolve(id).resolve("data").toString();
            platform.authToken="isolated-ratis-review-fixture-admin";
            platform.cluster=new ClusterConfig();
            platform.cluster.id=clusterId;
            platform.cluster.nodeId=id;
            platform.cluster.heartbeatMillis=250;
            platform.cluster.leaseMillis=8000;
            platform.cluster.ratis=new ClusterConfig.Ratis();
            platform.cluster.ratis.peers=peers;
            platform.cluster.ratis.commandKey=java.util.Base64.getEncoder().encodeToString(new byte[32]);
            var viewer=new PlatformConfig.User();
            viewer.id="fixture-viewer";
            viewer.token="isolated-ratis-review-fixture-viewer";
            platform.users.add(viewer);
            configs.add(platform);
        }
        return configs;
    }

    private static void checkRatisReview(PipelineConfig before,PipelineConfig after)throws Exception{
        var root=Files.createTempDirectory("rivomesh-ratis-target-review-");
        var configs=ratisFixturePlatforms(root,"target-addition-preview-fixture");
        var a=configs.get(0);var b=configs.get(1);var c=configs.get(2);
        String secret="ratis-saved-source-never-display";
        var source=(com.fasterxml.jackson.databind.node.ObjectNode)Codec.JSON.valueToTree(before);
        ((com.fasterxml.jackson.databind.node.ObjectNode)source.get("source")).put("password",secret);
        try(var ownerTasks=new TaskService(a);var entryTasks=new TaskService(b);var observerTasks=new TaskService(c);
            var owner=new ConsoleServer(a,ownerTasks);var entry=new ConsoleServer(b,entryTasks);var observer=new ConsoleServer(c,observerTasks);
            var http=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build()){
            owner.start();entry.start();observer.start();
            String taskPath="/api/tasks/"+before.pipelineId;
            String ownerBase="http://127.0.0.1:"+owner.port();
            String entryBase="http://127.0.0.1:"+entry.port();
            String observerBase="http://127.0.0.1:"+observer.port();
            String configuration=entryBase+taskPath+"/configuration";
            awaitRatisReadiness(http,List.of(ownerBase,entryBase,observerBase));
            consoleJson(http,entryBase+"/api/tasks",b.authToken,"POST",Map.of("config",source,"ownerNodeId","a"),
                    "ratis_review_fixture_create",202);
            var original=awaitRatisOwnerConfiguration(http,configuration,b.authToken);
            require("a".equals(original.path("ownerNodeId").asText()),"The entry obtained the configuration from another task owner");
            var candidate=((com.fasterxml.jackson.databind.node.ObjectNode)original.get("config")).deepCopy();
            ((com.fasterxml.jackson.databind.node.ArrayNode)candidate.get("targets")).add(Codec.JSON.valueToTree(after.targets.getLast()));
            var request=Map.of("config",candidate,"expectedRevision",original.path("revision").asText());
            consoleJson(http,configuration+"/validate",b.users.getFirst().token,"POST",request,null,403);
            var response=consoleJson(http,configuration+"/validate",b.authToken,"POST",request,null,200);
            var result=response.path("targetAdditionReview");
            var product=after.targets.getLast().productId();
            boolean jetStream=jetStream(after.targets.getLast());
            boolean pulsar="PULSAR".equals(product);
            String expectedStatus=jetStream?"UNSUPPORTED":pulsar?"BLOCKED":"READY";
            require(expectedStatus.equals(result.path("status").asText())&&result.path("readOnly").asBoolean()
                    &&"1".equals(result.path("observedStartSequence").asText())&&!result.has("approval"),
                    "Verified the database cut through the remote owner read, got "+result);
            if("KAFKA".equals(product)||jetStream||pulsar)
                require(!result.has("clusterApproval"),"The cut cannot approve this clustered destination");
            require(!response.toString().contains(before.journal.url)&&!response.toString().contains(SOURCE)
                    &&!response.toString().contains(secret),"Ratis owner review is redacted");
            var direct=consoleJson(http,ownerBase+taskPath+"/configuration/validate",a.authToken,"POST",request,null,200);
            require(result.equals(direct.path("targetAdditionReview")),"The owner and remote entry report the same read-only cut");
            if(jetStream){
                require("TARGET_ADDITION_JETSTREAM_ISOLATION_UNCONFIRMED".equals(result.path("code").asText()),
                        "An empty inventory does not establish isolation");
                checkRatisJetStreamIsolation(http,configuration,observerBase,b.authToken,before,after,candidate,
                        original.path("revision").asText());
            }
            if(pulsar){
                require("TARGET_ADDITION_PULSAR_ISOLATION_UNCONFIRMED".equals(result.path("code").asText()),
                        "The owner exposes the missing broker alias reservation with the observed PostgreSQL cut");
                var rival=admitRatisBrokerRival(http,observerBase,c.authToken,before,after.targets.getLast());
                var otherUrl=rival.targets.getFirst().url;
                require(!otherUrl.equals(after.targets.getLast().url)
                        &&rival.targets.getFirst().messaging.topic.equals(after.targets.getLast().messaging.topic),
                        "The existing stopped task uses the same topic via another endpoint spelling");
                var aliased=consoleJson(http,configuration+"/validate",b.authToken,"POST",request,null,200).path("targetAdditionReview");
                require(result.equals(aliased),"The stopped aliased configuration grants no physical topic approval");
            }
            var stale=consoleJson(http,configuration+"/validate",b.authToken,"POST",
                    Map.of("config",candidate,"expectedRevision","00000000-0000-0000-0000-000000000000"),null,409);
            require("REVISION_CHANGED".equals(stale.path("code").asText()),"Signed owner query preserves the expected revision");
            var apply=new LinkedHashMap<String,Object>(request);
            apply.put("approval","0".repeat(64)+"."+"0".repeat(64));
            apply.put("confirmOffline",true);
            var denied=consoleJson(http,configuration+"/target-addition",b.authToken,"POST",apply,"ratis_addition_refused",409);
            require("TARGET_ADDITION_CONSOLE_STANDALONE_REQUIRED".equals(denied.path("code").asText()),"Cluster apply remains disabled");
            if("KAFKA".equals(product)||jetStream||pulsar){
                String forged="ratis_without_physical_approval";
                apply.put("approval","ratis."+"0".repeat(64)+"."+"0".repeat(64));
                consoleJson(http,configuration+"/target-addition",b.authToken,"POST",apply,forged,202);
                var rejected=awaitRatisCommand(http,entryBase+taskPath+"/control-commands/"+forged,b.authToken,"REJECTED");
                require("TARGET_ADDITION_APPROVAL_INVALID".equals(rejected.path("code").asText()),"Owner rejects unissued approval");
            }

            var old=before.targets.getFirst();
            try(var connection=JdbcConnections.open(PipelineConfig.driver(old.product),old.url,old.username,old.password);
                var sql=connection.createStatement()){
                connection.setAutoCommit(false);
                String previous=reviewedMetadata(sql);
                sql.execute("LOCK TABLE sync_log.rm_job IN ACCESS EXCLUSIVE MODE");
                long start=System.nanoTime();
                var lockedReview=http.sendAsync(consoleRequest(configuration+"/validate",b.authToken,"POST",request,null),
                        HttpResponse.BodyHandlers.ofString());
                waitForConsoleJournalRead(sql);
                var other=consoleJson(http,observerBase+taskPath,c.authToken,"GET",null,null,200);
                require("a".equals(other.path("ownerNodeId").asText()),"Another entry can still obtain the owner's task view");
                var timed=lockedReview.get(7,TimeUnit.SECONDS);
                var blocked=Codec.JSON.readTree(timed.body()).path("targetAdditionReview");
                require(timed.statusCode()==200&&"BLOCKED".equals(blocked.path("status").asText())&&!blocked.has("approval")
                        &&System.nanoTime()-start<TimeUnit.SECONDS.toNanos(8),"Locked database returns a bounded review, got "+timed.body());
                require(previous.equals(reviewedMetadata(sql)),"Ratis preview leaves journal and original target metadata unchanged");
                connection.rollback();
            }
        }finally{
            try(var files=Files.walk(root)){
                for(var path:files.sorted(java.util.Comparator.reverseOrder()).toList())Files.deleteIfExists(path);
            }
        }
    }

    private static void checkRatisJetStreamIsolation(HttpClient http,String configuration,String observer,String token,
             PipelineConfig before,PipelineConfig after,com.fasterxml.jackson.databind.node.ObjectNode candidate,String revision)throws Exception{
        var existing=Codec.decode(Codec.encode(after),PipelineConfig.class);
        existing.pipelineId="stopped-jetstream-rival";
        existing.source.serverId=before.source.serverId+1;
        existing.targets.removeFirst();
        var target=existing.targets.getFirst();
        var direct=URI.create(target.url);
        require("127.0.0.1".equals(direct.getHost()),"The JetStream alias fixture uses loopback");
        target.url=new URI(direct.getScheme(),null,"localhost",direct.getPort(),null,null,null).toString();
        String claimedNamespace="retained_stopped_namespace";
        target.mappings.put("origin",claimedNamespace);
        existing.validate();
        requireBrokerDestinationAbsent(target);
        String request="ratis_existing_stopped_jetstream";
        consoleJson(http,observer+"/api/tasks",token,"POST",Map.of("config",existing,"ownerNodeId","c"),request,202);
        var rivalPath=observer+"/api/tasks/"+existing.pipelineId;
        awaitRatisCommand(http,rivalPath+"/control-commands/"+request,token,"SUCCEEDED");
        require("STOPPED".equals(consoleJson(http,rivalPath,token,"GET",null,null,200).path("desired").asText()),
                "A previously configured stopped task has never created its broker stream");

        var streamCollision=Map.of("config",candidate,"expectedRevision",revision);
        long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(12);
        while(true){
            var review=consoleJson(http,configuration+"/validate",token,"POST",streamCollision,null,200).path("targetAdditionReview");
            if("TARGET_ADDITION_JETSTREAM_STREAM_OBSERVED".equals(review.path("code").asText())){
                requireJetStreamCollisionResult(review,existing,target);
                break;
            }
            require("TARGET_ADDITION_JETSTREAM_ISOLATION_UNCONFIRMED".equals(review.path("code").asText())
                    &&System.nanoTime()<deadline,"The owner applied the stopped task's stream projection, got "+review);
            Thread.sleep(80);
        }

        var edited=candidate.deepCopy();
        var added=(com.fasterxml.jackson.databind.node.ObjectNode)edited.path("targets").get(1);
        var messaging=(com.fasterxml.jackson.databind.node.ObjectNode)added.path("messaging");
        messaging.put("stream","other_fixture_stream");
        var mappings=(com.fasterxml.jackson.databind.node.ObjectNode)added.path("mappings");
        mappings.put("origin",claimedNamespace);
        var subject=consoleJson(http,configuration+"/validate",token,"POST",Map.of("config",edited,"expectedRevision",revision),
                null,200).path("targetAdditionReview");
        require("TARGET_ADDITION_JETSTREAM_SUBJECT_OBSERVED".equals(subject.path("code").asText()),
                "Different streams with the same subjects conflict, got "+subject);
        requireJetStreamCollisionResult(subject,existing,target);
        mappings.put("origin","unused_fixture_namespace");
        var clear=consoleJson(http,configuration+"/validate",token,"POST",Map.of("config",edited,"expectedRevision",revision),
                null,200).path("targetAdditionReview");
        require("UNSUPPORTED".equals(clear.path("status").asText())
                &&"TARGET_ADDITION_JETSTREAM_ISOLATION_UNCONFIRMED".equals(clear.path("code").asText())
                &&clear.path("readOnly").asBoolean()&&!clear.has("approval")&&!clear.has("clusterApproval"),
                "No observed conflict still yields no permission to apply");
        requireBrokerDestinationAbsent(target);
        var uncreated=Codec.decode(Codec.encode(target),PipelineConfig.Target.class);
        uncreated.messaging.stream="other_fixture_stream";
        requireBrokerDestinationAbsent(uncreated);
    }

    private static void requireJetStreamCollisionResult(com.fasterxml.jackson.databind.JsonNode review,PipelineConfig existing,
                                                         PipelineConfig.Target target){
        require("BLOCKED".equals(review.path("status").asText())&&review.path("readOnly").asBoolean()
                &&!review.has("approval")&&!review.has("clusterApproval")
                &&!review.toString().contains(existing.pipelineId)&&!review.toString().contains(target.url)
                &&!review.toString().contains(target.mappings.get("origin")),
                "Conflicts redact the other task and do not issue approvals");
    }

    private static void requireKafkaAliasedCluster(PipelineConfig.Target target)throws Exception{
        var endpoint=URI.create(target.url);
        String direct=endpoint.getAuthority(),alias="localhost:"+endpoint.getPort();
        try(var first=Admin.create(Map.of("bootstrap.servers",direct));var second=Admin.create(Map.of("bootstrap.servers",alias))){
            var identity=first.describeCluster().clusterId().get(5,TimeUnit.SECONDS);
            require(identity!=null&&!direct.equals(alias)&&identity.equals(second.describeCluster().clusterId().get(5,TimeUnit.SECONDS)),
                    "Distinct bootstrap addresses reached the same Kafka cluster");
        }
        requireBrokerDestinationAbsent(target);
    }

    private static void checkFixedKafkaReadiness(PipelineConfig before,PipelineConfig after,TableSchema table,boolean append)throws Exception{
        var root=Files.createTempDirectory("rivomesh-fixed-kafka-readiness-");
        var configs=ratisFixturePlatforms(root,"fixed-kafka-readiness-fixture");
        for(var config:configs){
            config.cluster.ratis.fixedMessageRoutes=true;
            config.publicationOwnershipEvidence=true;
        }
        var owner=configs.get(0);
        var entry=configs.get(1);
        var peer=configs.get(2);
        var target=after.targets.getLast();
        var administrator=Codec.decode(Codec.encode(target),PipelineConfig.Target.class);
        administrator.username=System.getenv("TARGET_ADDITION_KAFKA_ADMIN");
        administrator.password=System.getenv("TARGET_ADDITION_KAFKA_ADMIN_PASSWORD");
        require(administrator.username!=null&&!administrator.username.equals(target.username),
                "The readiness probe uses a separate read-only Kafka account");
        var broker=kafkaProbeSettings(administrator,URI.create(target.url).getAuthority());
        String topic=target.messaging.topic;
        var started = new java.util.concurrent.CompletableFuture<PublicationOwnership.Grant>();
        TaskWorker.Factory recording = new TaskWorker.Factory(){
            @Override public TaskWorker start(Path config,Path log,int heap){throw new AssertionError("Expected a Kafka grant");}
            @Override public TaskWorker start(Path config,Path log,int heap,TaskWorker.LaunchOptions options)throws Exception{
                var verified=PublicationOwnership.Grant.open(options.grant().encoded(),before.pipelineId,Files.readAllBytes(config));
                started.complete(verified);
                return new TaskWorker(){
                    private boolean alive=true;
                    public boolean alive(){return alive;}
                    public int exitCode(){return 0;}
                    public void stop(){alive=false;}
                };
            }
        };
        try(var admin=Admin.create(broker);
            var tasksA=new TaskService(owner,new TaskBackend.Database(),recording);
            var tasksB=new TaskService(entry);var tasksC=new TaskService(peer);
            var a=new ConsoleServer(owner,tasksA);var b=new ConsoleServer(entry,tasksB);var c=new ConsoleServer(peer,tasksC);
            var http=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build()){
            createFixedTopic(admin,topic,1);
            var expected=fixedTopicIdentity(admin,topic);
            a.start();b.start();c.start();
            String entryBase="http://127.0.0.1:"+b.port(), peerBase="http://127.0.0.1:"+c.port();
            awaitRatisReadiness(http,List.of("http://127.0.0.1:"+a.port(),entryBase,peerBase));
            String path=entryBase+"/api/tasks/"+before.pipelineId+"/configuration";
            consoleJson(http,entryBase+"/api/tasks",entry.authToken,"POST",Map.of("config",before,"ownerNodeId","a"),
                    "ratis_fixed_kafka_base",202);
            var current=awaitRatisOwnerConfiguration(http,path,entry.authToken);
            String revision=current.path("revision").asText();
            var candidate=fixedKafkaDraft(current.path("config"),target,topic,expected);
            var request=Map.of("config",candidate,"expectedRevision",revision);
            consoleJson(http,path+"/validate",entry.users.getFirst().token,"POST",request,null,403);
            require("REVISION_CHANGED".equals(consoleJson(http,path+"/validate",entry.authToken,"POST",
                    Map.of("config",candidate,"expectedRevision","00000000-0000-0000-0000-000000000000"),null,409)
                    .path("code").asText()),"Fixed-topic qualification requires the exact task revision");

            var old=before.targets.getFirst();
            try(var database=JdbcConnections.open(PipelineConfig.driver(old.product),old.url,old.username,old.password);
                var sql=database.createStatement()){
                String untouched=reviewedMetadata(sql);
                var observed=fixedKafkaReview(http,path,entry.authToken,request,"KAFKA_FIXED_TOPIC_PREREQUISITES_OBSERVED");
                String cut=observed.path("sourceCutSha256").asText();
                require("OBSERVED".equals(observed.path("status").asText())&&cut.matches("[a-f0-9]{64}")
                        &&"1".equals(observed.path("observedStartSequence").asText())
                        &&"0".equals(observed.path("earliestOffset").asText())&&"0".equals(observed.path("latestOffset").asText())
                        &&"NO_CONFLICT_OBSERVED".equals(observed.path("authorityClaim").asText())
                        &&observed.path("readinessSha256").asText().matches("[a-f0-9]{64}"),
                        "Readiness binds the unchanged drained source cut and previously unused physical topic");
                var changed=candidate.deepCopy();
                changed.put("chunkSize",31);
                fixedKafkaReview(http,path,entry.authToken,Map.of("config",changed,"expectedRevision",revision),
                        "TARGET_ADDITION_CONFIG_SCOPE_CHANGED");
                var forged=new LinkedHashMap<String,Object>(request);
                forged.put("approval","ratis."+cut+"."+"0".repeat(64));
                forged.put("confirmOffline",true);
                forged.put("expectedOwnerNodeId","a");
                String requestId="ratis_fake_fixed_kafka_approval";
                consoleJson(http,path+"/target-addition",entry.authToken,"POST",forged,requestId,202);
                var rejected=awaitRatisCommand(http,entryBase+"/api/tasks/"+before.pipelineId+"/control-commands/"+requestId,
                        entry.authToken,"REJECTED");
                require("TARGET_ADDITION_APPROVAL_INVALID".equals(rejected.path("code").asText()),"The cut digest grants no apply authorization");

                var alias=URI.create(target.url);
                var reserved=Codec.decode(Codec.encode(target),PipelineConfig.Target.class);
                reserved.url=new URI(alias.getScheme(),null,"localhost",alias.getPort(),null,null,null).toString();
                reserved.messaging.autoCreate=false;
                reserved.messaging.physicalTopic=expected;
                reserved.syncMode=PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL;
                var another=new PipelineConfig();
                another.pipelineId="existing-fixed-kafka-owner";
                another.source.clusterId=before.source.clusterId;
                another.source.username=before.source.username;
                another.source.serverId=before.source.serverId+1;
                another.databases.add("origin");
                another.targets.add(reserved);
                another.publicationHistoryFromFirstSend=true;
                var document=(com.fasterxml.jackson.databind.node.ObjectNode)Codec.JSON.valueToTree(another);
                ((com.fasterxml.jackson.databind.node.ObjectNode)document.path("journal")).remove("path");
                String reserveId="ratis_fixed_kafka_stop_owner";
                consoleJson(http,peerBase+"/api/tasks",peer.authToken,"POST",Map.of("config",document,"ownerNodeId","c"),reserveId,202);
                awaitRatisCommand(http,peerBase+"/api/tasks/"+another.pipelineId+"/control-commands/"+reserveId,peer.authToken,"SUCCEEDED");
                var occupied=fixedKafkaReview(http,path,entry.authToken,request,"KAFKA_FIXED_TOPIC_OWNED");
                require("OCCUPIED".equals(occupied.path("authorityClaim").asText())&&"0".equals(occupied.path("latestOffset").asText())
                                &&!occupied.toString().contains(another.pipelineId),
                        "A stopped task's physical claim blocks another alias before any broker send");

                String used=topic+"_used";
                createFixedTopic(admin,used,1);
                var usedIdentity=fixedTopicIdentity(admin,used);
                var useRequest=Map.of("config",fixedKafkaDraft(current.path("config"),target,used,usedIdentity),"expectedRevision",revision);
                try(var writer=new KafkaProducer<>(broker,new StringSerializer(),new StringSerializer())){
                    writer.send(new ProducerRecord<>(used,0,"fixture","seeded elsewhere")).get(5,TimeUnit.SECONDS);
                }
                var usedReview=fixedKafkaReview(http,path,entry.authToken,useRequest,"KAFKA_FIXED_TOPIC_NONEMPTY");
                require("1".equals(usedReview.path("latestOffset").asText()),"Nonempty native topic's high watermark");
                var partition=new TopicPartition(used,0);
                admin.deleteRecords(Map.of(partition,RecordsToDelete.beforeOffset(1))).all().get(8,TimeUnit.SECONDS);
                var purged=fixedKafkaReview(http,path,entry.authToken,useRequest,"KAFKA_FIXED_TOPIC_NONEMPTY");
                require("1".equals(purged.path("earliestOffset").asText())&&"1".equals(purged.path("latestOffset").asText()),
                        "A formerly used topic remains blocked after deletion of its records");
                admin.deleteTopics(List.of(used)).all().get(8,TimeUnit.SECONDS);
                createFixedTopic(admin,used,1);
                awaitRecreatedKafkaTopic(admin,used,usedIdentity);
                fixedKafkaReview(http,path,entry.authToken,useRequest,"KAFKA_FIXED_TOPIC_ID_CHANGED");

                String wide=topic+"_wide";
                createFixedTopic(admin,wide,2);
                var shape=fixedKafkaDraft(current.path("config"),target,wide,fixedTopicIdentity(admin,wide));
                fixedKafkaReview(http,path,entry.authToken,Map.of("config",shape,"expectedRevision",revision),"KAFKA_FIXED_TOPIC_PARTITION_INVALID");
                require(untouched.equals(reviewedMetadata(sql)),"Readiness never updates journal metadata");
                require(admin.listOffsets(Map.of(new TopicPartition(topic,0),OffsetSpec.latest())).all().get(5,TimeUnit.SECONDS)
                        .get(new TopicPartition(topic,0)).offset()==0,"Readiness never publishes records");
            }
            if(append)checkFixedKafkaAppend(http,entryBase,entry.authToken,current,admin,before,after,table,started);
        }finally{
            try(var files=Files.walk(root)){
                for(var path:files.sorted(java.util.Comparator.reverseOrder()).toList())Files.deleteIfExists(path);
            }
        }
    }

    private static void checkFixedKafkaAppend(HttpClient http,String entry,String token,
            com.fasterxml.jackson.databind.JsonNode current,Admin admin,PipelineConfig before,PipelineConfig after,
            TableSchema table,java.util.concurrent.CompletableFuture<PublicationOwnership.Grant> started)throws Exception{
        var added=after.targets.getLast();
        String topic=added.messaging.topic+"_append";
        createFixedTopic(admin,topic,1);
        var identity=fixedTopicIdentity(admin,topic);
        var candidate=fixedKafkaDraft(current.path("config"),added,topic,identity);
        ((com.fasterxml.jackson.databind.node.ObjectNode)candidate.path("targets").get(1).path("messaging")).put("kafkaAppend",true);
        String task=entry+"/api/tasks/"+before.pipelineId;
        String revision=current.path("revision").asText();
        var preview=consoleJson(http,task+"/configuration/validate",token,"POST",
                Map.of("config",candidate,"expectedRevision",revision),null,200).path("targetAdditionReview");
        require("READY".equals(preview.path("status").asText())
                &&"1".equals(preview.path("observedStartSequence").asText()),"Kafka append cut: "+preview);
        String proof=preview.path("clusterApproval").asText();
        require(proof.matches("ratis\\.[a-f0-9]{64}\\.[a-f0-9]{64}"),"Ratis signs an unused native topic.");
        String operation="ratis_apply_fixed_kafka";
        consoleJson(http,task+"/configuration/target-addition",token,"POST",Map.of("config",candidate,"expectedRevision",revision,
                "approval",proof,"confirmOffline",true,"expectedOwnerNodeId","a"),operation,202);
        awaitRatisCommand(http,task+"/control-commands/"+operation,token,"SUCCEEDED");
        var configured=awaitRatisOwnerConfiguration(http,task+"/configuration",token);
        require(configured.path("config").path("targets").get(1).path("messaging").path("physicalTopic")
                .path("topicId").asText().equals(identity.topicId()),"Owner configuration keeps the original Topic ID");
        var partition=new TopicPartition(topic,0);
        require(kafkaOffset(admin,partition,OffsetSpec.latest())==0,"Offline apply creates no broker records");
        consoleJson(http,task+"/actions",token,"POST",Map.of("action","START",
                "expectedRevision",configured.path("revision").asText(),"expectedOwnerNodeId","a"),"ratis_start_fixed_append",202);
        var grant=started.get(20,TimeUnit.SECONDS);
        require(grant.member()!=null&&grant.historyOrigin()==null,"Ratis issues the current active worker grant");
        added.messaging.topic=topic;
        added.messaging.physicalTopic=identity;
        added.messaging.autoCreate=false;
        added.messaging.setLegacyBrokerOption("kafkaAppend",io.github.rivomesh.cdc.Codec.JSON.valueToTree(true));
        var physicalGrant=PipelineConfig.class.getDeclaredField("publicationOwnershipGrant");
        physicalGrant.setAccessible(true);
        physicalGrant.set(after,grant);
        after.validate();
        try(var journal=new JdbcJournal(after.journalSettings())){
            journal.initialize(after.fingerprint(),GENERATION,after.subscribers());
            var lease=journal.claim("fixed-kafka-publisher-first",30000);
            var snapshot=journal.snapshot("source",table.id);
            try(var sink=openMessages(after,added,journal,lease)){
                prepareMessages(lease,sink,table);
                require(kafkaOffset(admin,partition,OffsetSpec.latest())==2,"Native start receipt precedes the one SCHEMA record");
                require(journal.append(lease,transaction(table,3))==2,"First post-cut transaction");
                require(dispatcher(journal,lease,sink,table,snapshot,position(2)).drain(10)==1,"First native transaction");
            }
            journal.release(lease);
            nativeRestartStage("KAFKA","stop");
            var capture=journal.claim("fixed-kafka-publisher-outage",30000);
            require(journal.append(capture,transaction(table,4))==3,"Second post-cut transaction stays in the journal");
            journal.release(capture);
            nativeRestartStage("KAFKA","start");
            var resumed=journal.claim("fixed-kafka-publisher-resume",30000);
            try(var sink=openMessages(after,added,journal,resumed)){
                prepareMessages(resumed,sink,table);
                require(dispatcher(journal,resumed,sink,table,snapshot,position(2)).drain(10)==1,"Restart resumes the first native cut");
            }
            require(kafkaOffset(admin,partition,OffsetSpec.latest())==8,"Exactly one marker, one SCHEMA and two transactions");
            require(journal.subscriptions().stream().anyMatch(s->added.id.equals(s.id)&&s.acknowledged==3),"No gaps in the new subscription");
            admin.deleteRecords(Map.of(partition,RecordsToDelete.beforeOffset(8))).all().get(8,TimeUnit.SECONDS);
            try(var sink=openMessages(after,added,journal,resumed)){
                sink.activate(resumed.epoch);
                refuses("KAFKA_APPEND_RECEIPT_CHANGED",()->sink.prepare(resumed.epoch,table));
            }
            require(journal.subscriptions().stream().anyMatch(s->added.id.equals(s.id)&&s.acknowledged==3),"Lost native receipt preserves the ACK");
            journal.release(resumed);
        }
    }

    private static long kafkaOffset(Admin admin,TopicPartition partition,OffsetSpec offset)throws Exception{
        return admin.listOffsets(Map.of(partition,offset)).partitionResult(partition).get(8,TimeUnit.SECONDS).offset();
    }

    private static com.fasterxml.jackson.databind.JsonNode fixedKafkaReview(HttpClient http,String path,String token,
                                                                             Object request,String code)throws Exception{
        var response=consoleJson(http,path+"/validate",token,"POST",request,null,200);
        var result=response.path("fixedKafkaReadiness");
        require(result.path("readOnly").asBoolean()&&code.equals(result.path("code").asText())
                        &&!result.has("approval")&&!result.has("clusterApproval")&&!response.has("targetAdditionReview"),
                "Expected read-only fixed topic code "+code+", got "+result);
        return result;
    }

    private static com.fasterxml.jackson.databind.node.ObjectNode fixedKafkaDraft(com.fasterxml.jackson.databind.JsonNode base,
            PipelineConfig.Target prototype,String name,PublicationOwnership.Topic identity){
        var candidate=(com.fasterxml.jackson.databind.node.ObjectNode)base.deepCopy();
        var target=Codec.decode(Codec.encode(prototype),PipelineConfig.Target.class);
        target.messaging.topic=name;
        target.messaging.physicalTopic=identity;
        target.messaging.autoCreate=false;
        ((com.fasterxml.jackson.databind.node.ArrayNode)candidate.path("targets")).add(Codec.JSON.valueToTree(target));
        return candidate;
    }

    private static void createFixedTopic(Admin admin,String name,int partitions)throws Exception{
        admin.createTopics(List.of(new NewTopic(name,partitions,(short)1).configs(Map.of(
                "cleanup.policy","delete","retention.ms","-1","retention.bytes","-1","min.insync.replicas","1",
                "max.message.bytes","2097152","unclean.leader.election.enable","false"))))
                .all().get(8,TimeUnit.SECONDS);
    }

    private static PublicationOwnership.Topic fixedTopicIdentity(Admin admin,String name)throws Exception{
        String cluster=admin.describeCluster().clusterId().get(5,TimeUnit.SECONDS);
        var description=admin.describeTopics(List.of(name)).topicNameValues().get(name).get(5,TimeUnit.SECONDS);
        return new PublicationOwnership.Topic(Codec.sha256("KAFKA:"+cluster),description.topicId().toString());
    }

    private static void awaitRecreatedKafkaTopic(Admin admin,String name,PublicationOwnership.Topic previous)throws Exception{
        long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(10);
        do{
            try{
                if(!previous.equals(fixedTopicIdentity(admin,name)))return;
            }catch(java.util.concurrent.ExecutionException missing){
                if(!(missing.getCause() instanceof org.apache.kafka.common.errors.UnknownTopicOrPartitionException))throw missing;
            }
            Thread.sleep(80);
        }while(System.nanoTime()<deadline);
        throw new AssertionError("The recreated Kafka name did not expose a new UUID");
    }

    private static Map<String,Object> kafkaProbeSettings(PipelineConfig.Target target,String bootstrap){
        return Map.of("bootstrap.servers",bootstrap,"security.protocol","SASL_SSL","sasl.mechanism","SCRAM-SHA-512",
                "sasl.jaas.config","org.apache.kafka.common.security.scram.ScramLoginModule required username=\""
                        +target.username+"\" password=\""+target.password+"\";",
                "default.api.timeout.ms",8000,"request.timeout.ms",5000);
    }

    static PipelineConfig checkRatisApplyRecovery(PipelineConfig before,PipelineConfig after)throws Exception{
        var root=Files.createTempDirectory("rivomesh-ratis-target-apply-");
        var configs=ratisFixturePlatforms(root,"target-addition-apply-fixture");
        var a=configs.get(0);var b=configs.get(1);var c=configs.get(2);
        String taskPath="/api/tasks/"+before.pipelineId,requestId="ratis_managed_addition";
        String receipt=taskPath+"/control-commands/"+requestId;
        var state=root.resolve("a/data/controller.json");
        var interrupted=root.resolve("a/pending-controller.json");
        var target=after.targets.getLast();
        boolean classic="ACTIVEMQ_CLASSIC".equals(target.productId());
        boolean rocket="ROCKETMQ".equals(target.productId());
        boolean pulsar="PULSAR".equals(target.productId())&&target.messaging.legacyBrokerOption("pulsarDedicatedTopic").asBoolean();
        boolean rabbit="RABBITMQ".equals(target.productId())&&!target.messaging.legacyBrokerOption("rabbitOfflineOwnerNode").isNull();
        boolean reservedNats=io.github.rivomesh.cdc.MessageDestinationReservations.additionProfile(target);
        boolean dedicated=classic||"ACTIVEMQ_ARTEMIS".equals(target.productId())||rocket||pulsar;
        PipelineConfig rival=null;
        LinkedHashMap<String,Object> request;
        try(var entryTasks=new TaskService(b);var observerTasks=new TaskService(c);
            var entry=new ConsoleServer(b,entryTasks);var observer=new ConsoleServer(c,observerTasks);
            var http=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build()){
            String entryBase="http://127.0.0.1:"+entry.port();
            String observerBase="http://127.0.0.1:"+observer.port();
            String config=entryBase+taskPath+"/configuration";
            try(var ownerTasks=new TaskService(a);var owner=new ConsoleServer(a,ownerTasks)){
                owner.start();entry.start();observer.start();
                awaitRatisReadiness(http,List.of("http://127.0.0.1:"+owner.port(),entryBase,observerBase));
                consoleJson(http,entryBase+"/api/tasks",b.authToken,"POST",Map.of("config",before,"ownerNodeId","a"),
                        "ratis_apply_fixture_create",202);
                var original=awaitRatisOwnerConfiguration(http,config,b.authToken);
                var candidate=((com.fasterxml.jackson.databind.node.ObjectNode)original.get("config")).deepCopy();
                ((com.fasterxml.jackson.databind.node.ArrayNode)candidate.get("targets")).add(Codec.JSON.valueToTree(after.targets.getLast()));
                String revision=original.path("revision").asText();
                request=new LinkedHashMap<>(Map.of("config",candidate,"expectedRevision",revision));
                if(rabbit||rocket||reservedNats)consoleJson(http,config+"/validate",b.users.getFirst().token,"POST",request,null,403);
                if(reservedNats)checkReservedJetStreamPreview(http,config,observerBase,b,c,before,after,candidate,revision);
                if(rabbit){
                    var wrongOwner=candidate.deepCopy();
                    ((com.fasterxml.jackson.databind.node.ObjectNode)wrongOwner.path("targets").get(1).path("messaging"))
                            .put("rabbitOfflineOwnerNode","c");
                    var rejected=consoleJson(http,config+"/validate",b.authToken,"POST",
                            Map.of("config",wrongOwner,"expectedRevision",revision),null,200).path("targetAdditionReview");
                    require("RABBIT_OFFLINE_RATIS_WRONG_OWNER".equals(rejected.path("code").asText())
                            &&!rejected.has("clusterApproval"),"A different execution node cannot approve the loopback broker");
                }
                var preview=consoleJson(http,config+"/validate",b.authToken,"POST",request,null,200).path("targetAdditionReview");
                var proof=preview.path("clusterApproval").asText();
                require("READY".equals(preview.path("status").asText())&&preview.path("readOnly").asBoolean()
                        &&!preview.has("approval")&&proof.startsWith("ratis."),"Clustered apply uses its own signed cut: "+preview);
                if(rabbit)require("TARGET_ADDITION_RABBIT_ORIGIN_VERIFIED".equals(preview.path("code").asText()),
                        "The signed approval requires native Rabbit evidence");
                if(rabbit){
                    var local=consoleJson(http,"http://127.0.0.1:"+owner.port()+taskPath+"/configuration/validate",
                            a.authToken,"POST",request,null,200).path("targetAdditionReview");
                    require(proof.equals(local.path("clusterApproval").asText())
                                    &&!local.toString().contains(target.password)
                                    &&!local.toString().contains(System.getenv("RIVOMESH_RABBIT_REVIEW_PASSWORD")),
                            "Both entry paths return the same signed cut with credentials redacted");
                }
                request.put("approval",proof);
                request.put("confirmOffline",true);
                if(rabbit||rocket||reservedNats)consoleJson(http,config+"/target-addition",b.users.getFirst().token,"POST",request,requestId,403);
                request.put("expectedOwnerNodeId","c");
                require("RATIS_TASK_OWNER_MISMATCH".equals(consoleJson(http,config+"/target-addition",b.authToken,"POST",
                        request,requestId,409).path("code").asText()),"A competing owner cannot stage the approved cut");
                request.put("expectedOwnerNodeId","a");
                String alternateConfig=observerBase+taskPath+"/configuration";
                Map<String,Object> alternate=classic||rocket||pulsar||reservedNats
                        ?reviewDedicatedAliasCandidate(http,alternateConfig,c.authToken,candidate,target,revision,proof):null;

                var old=before.targets.getFirst();
                try(var database=JdbcConnections.open(PipelineConfig.driver(old.product),old.url,old.username,old.password);
                    var sql=database.createStatement()){
                    database.setAutoCommit(false);
                    sql.execute("LOCK TABLE sync_log.rm_job IN ACCESS EXCLUSIVE MODE");
                    var queued=consoleJson(http,config+"/target-addition",b.authToken,"POST",request,requestId,202);
                    require("QUEUED".equals(queued.path("phase").asText()),"A remote entry durably queued the application");
                    awaitRatisCommand(http,entryBase+receipt,b.authToken,"ACCEPTED");
                    var saved=Codec.JSON.readTree(Files.readString(state));
                    var operation=saved.path("tasks").path(before.pipelineId).path("operations").get(0);
                    require(saved.path("requests").has(requestId)&&operation.path("targetAddition").path("clustered").asBoolean(),
                            "Owner persisted original revision, candidate, approved cut and pending command before SQL");
                    require("OPERATION_PENDING".equals(consoleJson(http,observerBase+taskPath+"/actions",c.authToken,"POST",
                            Map.of("action","START","expectedRevision",revision,"expectedOwnerNodeId","a"),
                            "ratis_addition_competing_start",409).path("code").asText()),"The active Raft command blocks competing starts");
                    if(alternate!=null){
                        require("OPERATION_PENDING".equals(consoleJson(http,alternateConfig+"/target-addition",c.authToken,"POST",
                                alternate,"ratis_competing_broker_candidate",409).path("code").asText()),
                                "A second signed candidate via another entry cannot own the same physical publication route");
                        require("TASK_EXISTS".equals(consoleJson(http,observerBase+"/api/tasks",c.authToken,"POST",
                                Map.of("config",before,"ownerNodeId","c"),"ratis_broker_duplicate_placement",409).path("code").asText()),
                                "Another owner cannot register the same task ID");
                    }
                    Files.move(state,interrupted);
                    Files.createDirectory(state);
                    if(rabbit)Files.createFile(rabbitRestartDirectory().resolve("kill-at-final-head"));
                    database.rollback();
                    boolean rabbitCluster=rabbit&&"true".equals(System.getenv("TARGET_ADDITION_RABBIT_CLUSTER_FIXTURE"));
                    waitForFingerprint(sql,after.fingerprint(),rabbitCluster?100:rabbit?48:15);
                    var visible=consoleJson(http,config,b.authToken,"GET",null,null,200);
                    require(visible.path("config").path("targets").size()==1,"Raft kept the original projection while owner publication was interrupted");
                    if(pulsar)requireOrdinaryPulsarClaimRejected(http,observerBase,c.authToken,before,target);
                    if(rabbit){
                        requireRabbitRivalsRejected(http,observerBase,c.authToken,before,target,"staged");
                        stopRabbitAfterOwnerCommit();
                    }else if(reservedNats)requireReservedJetStreamRivalsRejected(http,observerBase,c.authToken,before,target,"staged");
                    else if(dedicated)rival=admitRatisBrokerRival(http,observerBase,c.authToken,before,target);
                    else requireRatisRedisCollision(http,observerBase,c.authToken,before,after,"during-reservation");
                }
            }
            Files.delete(state);
            Files.move(interrupted,state);
            try(var recoveredTasks=new TaskService(a);var recovered=new ConsoleServer(a,recoveredTasks)){
                recovered.start();
                var finished=awaitRatisCommand(http,entryBase+receipt,b.authToken,"SUCCEEDED");
                require("TARGET_ADDITION_ALREADY_APPLIED".equals(finished.path("code").asText()),
                        "Reopened owner settled the committed cut rather than applying another cut");
                var published=consoleJson(http,config,b.authToken,"GET",null,null,200);
                require(published.path("config").path("targets").size()==2,"Raft published the staged candidate when resources settled");
                require("STOPPED".equals(consoleJson(http,entryBase+taskPath,b.authToken,"GET",null,null,200).path("desired").asText()),
                        "The task remains stopped after recovery");
                var replay=consoleJson(http,config+"/target-addition",b.authToken,"POST",request,requestId,202);
                require(replay.equals(finished),"Repeated approval and request return the original Ratis command receipt");
                if(rabbit)requireRabbitRivalsRejected(http,observerBase,c.authToken,before,target,"settled");
                else if(reservedNats)requireReservedJetStreamRivalsRejected(http,observerBase,c.authToken,before,target,"settled");
                else if(!dedicated)requireRatisRedisCollision(http,observerBase,c.authToken,before,after,"after-settlement");
            }
            return rival;
        }finally{
            try(var files=Files.walk(root)){
                for(var path:files.sorted(java.util.Comparator.reverseOrder()).toList())Files.deleteIfExists(path);
            }
        }
    }

    private static void requireRabbitRivalsRejected(HttpClient http,String base,String token,PipelineConfig before,
                                                     PipelineConfig.Target existing,String phase)throws Exception{
        for(boolean ordinary:List.of(true,false)){
            var rival=Codec.JSON.convertValue(before,PipelineConfig.class);
            rival.pipelineId="rabbit-"+phase+(ordinary?"-ordinary":"-prepared");
            rival.source.serverId=ordinary?200:201;
            var target=Codec.JSON.convertValue(existing,PipelineConfig.Target.class);
            URI endpoint=URI.create(target.url);
            String alias=endpoint.getPath().replace("rivo.","rivo%2E");
            int port=endpoint.getPort()==65535?5672:endpoint.getPort()+1;
            target.url="amqp://"+(ordinary?"localhost":"127.0.0.1")+":"+port+alias;
            target.mappings.put("origin","other");
            if(ordinary){
                target.messaging.setLegacyBrokerOption("rabbitOfflineOrigin",io.github.rivomesh.cdc.Codec.JSON.valueToTree(null));
                target.messaging.setLegacyBrokerOption("rabbitOfflineOwnerNode",io.github.rivomesh.cdc.Codec.JSON.valueToTree(null));
            }else target.messaging.setLegacyBrokerOption("rabbitOfflineOwnerNode",io.github.rivomesh.cdc.Codec.JSON.valueToTree("c"));
            rival.targets=new ArrayList<>(List.of(target));
            String request=rival.pipelineId+"-claim";
            consoleJson(http,base+"/api/tasks",token,"POST",Map.of("config",rival,"ownerNodeId","c"),request,202);
            var rejected=awaitRatisCommand(http,base+"/api/tasks/"+rival.pipelineId+"/control-commands/"+request,token,"REJECTED");
            require((ordinary?"RABBIT_OFFLINE_RATIS_VHOST_RESERVED":"DESTINATION_OVERLAP").equals(rejected.path("code").asText()),
                    "Whole-vhost scope protects alternate endpoints and encoded aliases while "+phase+": "+rejected);
        }
    }

    private static void stopRabbitAfterOwnerCommit()throws Exception{
        var directory=rabbitRestartDirectory();
        Files.writeString(directory.resolve("stop-request"),"native Postgres committed");
        long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(15);
        while(System.nanoTime()<deadline){
            if(Files.exists(directory.resolve("stop-completed")))return;
            Thread.sleep(80);
        }
        throw new AssertionError("Broker interruption did not finish");
    }

    private static java.nio.file.Path rabbitRestartDirectory(){
        return java.nio.file.Path.of(System.getenv("TARGET_ADDITION_RABBIT_RESTART_DIR"));
    }

    private static Map<String,Object> reviewDedicatedAliasCandidate(HttpClient http,String configuration,String token,
            com.fasterxml.jackson.databind.node.ObjectNode candidate,PipelineConfig.Target target,String revision,String firstApproval)throws Exception{
        var alternate=candidate.deepCopy();
        ((com.fasterxml.jackson.databind.node.ArrayNode)alternate.path("targets")).set(1,Codec.JSON.valueToTree(brokerAlias(target)));
        var request=new LinkedHashMap<String,Object>(Map.of("config",alternate,"expectedRevision",revision));
        var review=consoleJson(http,configuration+"/validate",token,"POST",request,null,200).path("targetAdditionReview");
        String approval=review.path("clusterApproval").asText();
        require("READY".equals(review.path("status").asText())&&approval.startsWith("ratis.")&&!firstApproval.equals(approval),
                "The other control entry signed its own candidate with the same logical destination");
        request.put("approval",approval);
        request.put("confirmOffline",true);
        request.put("expectedOwnerNodeId","a");
        return request;
    }

    private static void checkReservedJetStreamPreview(HttpClient http,String configuration,String peerBase,
            PlatformConfig entry,PlatformConfig peer,PipelineConfig before,PipelineConfig after,
            com.fasterxml.jackson.databind.node.ObjectNode candidate,String revision)throws Exception{
        var target=after.targets.getLast();
        var existing=jetStreamRival(before,target,"existing-jetstream-claim",80,"_rmjs_stopped_stream","_rmjs_stopped_subject");
        String create="ratis_reserved_jetstream_existing";
        consoleJson(http,peerBase+"/api/tasks",peer.authToken,"POST",Map.of("config",existing,"ownerNodeId","c"),create,202);
        String existingTask=peerBase+"/api/tasks/"+existing.pipelineId;
        awaitRatisCommand(http,existingTask+"/control-commands/"+create,peer.authToken,"SUCCEEDED");
        requireBrokerDestinationAbsent(existing.targets.getFirst());
        var peerConfiguration=awaitRatisOwnerConfiguration(http,existingTask+"/configuration",peer.authToken);
        var unreservedEdit=((com.fasterxml.jackson.databind.node.ObjectNode)peerConfiguration.get("config")).deepCopy();
        ((com.fasterxml.jackson.databind.node.ObjectNode)unreservedEdit.path("targets").get(0).path("messaging"))
                .put("stream","_rmjs_edit_attempt");
        String edit="ratis_jetstream_reserved_edit";
        consoleJson(http,existingTask+"/configuration",peer.authToken,"PUT",Map.of("config",unreservedEdit,
                "expectedRevision",peerConfiguration.path("revision").asText()),edit,202);
        var refused=awaitRatisCommand(http,existingTask+"/control-commands/"+edit,peer.authToken,"REJECTED");
        require("JETSTREAM_RESERVED_ROUTE_CREATE_OR_APPEND_ONLY".equals(refused.path("code").asText()),
                "Generic configuration edits cannot bypass reserved resource admission, got "+refused);

        var collision=brokerAlias(target);
        collision.messaging.stream=existing.targets.getFirst().messaging.stream;
        requireReservedJetStreamReview(http,configuration,entry.authToken,candidate,revision,collision,
                "TARGET_ADDITION_JETSTREAM_STREAM_OWNED");
        collision.messaging.stream=target.messaging.stream;
        collision.mappings.clear();
        collision.mappings.putAll(existing.targets.getFirst().mappings);
        requireReservedJetStreamReview(http,configuration,entry.authToken,candidate,revision,collision,
                "TARGET_ADDITION_JETSTREAM_SUBJECT_OWNED");

        var originalReview=OfflineTargetAddition.ownerReview(before,after,System.nanoTime()+TimeUnit.SECONDS.toNanos(5));
        require(originalReview.cutSha256()!=null,"The unoccupied native broker and stopped journal produce a cut");
        try(var connection=nats(target)){
            var management=connection.jetStreamManagement();
            management.addStream(StreamConfiguration.builder().name(target.messaging.stream).subjects("fixture.foreign_name").build());
            try{
                requireReservedJetStreamReview(http,configuration,entry.authToken,candidate,revision,target,
                        "TARGET_ADDITION_JETSTREAM_BROKER_STREAM_EXISTS");
            }finally{management.deleteStream(target.messaging.stream);}
            String external="fixture_external_wildcard";
            management.addStream(StreamConfiguration.builder().name(external)
                    .subjects(target.mappings.get("origin")+".>").build());
            try{
                requireReservedJetStreamReview(http,configuration,entry.authToken,candidate,revision,target,
                        "TARGET_ADDITION_JETSTREAM_BROKER_SUBJECT_EXISTS");
                refuses("TARGET_ADDITION_JETSTREAM_BROKER_SUBJECT_EXISTS",()->OfflineTargetAddition.applyOwnerReviewed(
                        before,after,originalReview.cutSha256(),()->{},()->{}));
                try(var journal=new JdbcJournal(before.existingJournalSettings())){
                    journal.verifyIdentity(before.fingerprint(),before.subscribers());
                }
            }finally{management.deleteStream(external);}
        }
        var unavailable=brokerAlias(target);
        try(var closedPort=new ServerSocket(0)){
            unavailable.url="nats://127.0.0.1:"+closedPort.getLocalPort();
            requireReservedJetStreamReview(http,configuration,entry.authToken,candidate,revision,unavailable,
                    "TARGET_ADDITION_JETSTREAM_BROKER_UNVERIFIED");
        }
        requireBrokerDestinationAbsent(target);
    }

    private static void requireReservedJetStreamReview(HttpClient http,String configuration,String token,
            com.fasterxml.jackson.databind.node.ObjectNode candidate,String revision,PipelineConfig.Target target,String code)throws Exception{
        var changed=candidate.deepCopy();
        ((com.fasterxml.jackson.databind.node.ArrayNode)changed.path("targets")).set(1,Codec.JSON.valueToTree(target));
        var review=consoleJson(http,configuration+"/validate",token,"POST",Map.of("config",changed,"expectedRevision",revision),
                null,200).path("targetAdditionReview");
        require("BLOCKED".equals(review.path("status").asText())&&code.equals(review.path("code").asText())
                        &&!review.has("clusterApproval")&&"1".equals(review.path("observedStartSequence").asText()),
                "The reserved JetStream overlap is blocked with the original cut: "+review);
    }

    private static void requireReservedJetStreamRivalsRejected(HttpClient http,String base,String token,
            PipelineConfig before,PipelineConfig.Target protectedTarget,String phase)throws Exception{
        for(int variant=0;variant<2;variant++){
            String task="ratis-nats-"+phase+"-"+variant;
            String stream=variant==0?protectedTarget.messaging.stream:"_rmjs_other_"+phase;
            String namespace=variant==0?"_rmjs_other_"+phase:protectedTarget.mappings.get("origin");
            var rival=jetStreamRival(before,protectedTarget,task,100+variant,stream,namespace);
            String request=task+"-claim";
            consoleJson(http,base+"/api/tasks",token,"POST",Map.of("config",rival,"ownerNodeId","c"),request,202);
            var rejected=awaitRatisCommand(http,base+"/api/tasks/"+task+"/control-commands/"+request,token,"REJECTED");
            require("DESTINATION_OVERLAP".equals(rejected.path("code").asText()),"The Ratis claim protects both keys while "+phase);
        }
    }

    private static PipelineConfig jetStreamRival(PipelineConfig before,PipelineConfig.Target original,String task,
                                                 long serverOffset,String stream,String namespace)throws Exception{
        var rival=Codec.decode(Codec.encode(before),PipelineConfig.class);
        rival.pipelineId=task;
        rival.source.serverId+=serverOffset;
        var target=brokerAlias(original);
        target.messaging.stream=stream;
        target.mappings.put("origin",namespace);
        rival.targets.clear();
        rival.targets.add(target);
        rival.validate();
        return rival;
    }

    private static PipelineConfig admitRatisBrokerRival(HttpClient http,String endpoint,String token,PipelineConfig before,
                                                        PipelineConfig.Target target)throws Exception{
        var rival=Codec.decode(Codec.encode(before),PipelineConfig.class);
        rival.pipelineId=target.id+"-alias-rival";
        rival.source.serverId=before.source.serverId+1;
        rival.targets.clear();
        rival.targets.add(brokerAlias(target));
        rival.validate();
        String request="ratis_broker_alias_rival";
        consoleJson(http,endpoint+"/api/tasks",token,"POST",Map.of("config",rival,"ownerNodeId","c"),request,202);
        awaitRatisCommand(http,endpoint+"/api/tasks/"+rival.pipelineId+"/control-commands/"+request,token,"SUCCEEDED");
        return rival;
    }

    private static void requireOrdinaryPulsarClaimRejected(HttpClient http,String endpoint,String token,PipelineConfig before,
                                                           PipelineConfig.Target target)throws Exception{
        var ordinary=Codec.decode(Codec.encode(before),PipelineConfig.class);
        ordinary.pipelineId="ordinary-pulsar-alias-rival";
        ordinary.source.serverId=before.source.serverId+2;
        ordinary.targets.clear();
        var requestTarget=brokerAlias(target);
        requestTarget.url=localhostAlias(target.url);
        requestTarget.messaging.setLegacyBrokerOption("pulsarDedicatedTopic",io.github.rivomesh.cdc.Codec.JSON.valueToTree(false));
        ordinary.targets.add(requestTarget);
        ordinary.validate();
        requestTarget.messaging.topic=pulsarTopic(target,binding(target));
        try{
            ordinary.validate();
            throw new AssertionError("The ordinary parser accepted the reserved name");
        }catch(IllegalArgumentException reserved){
            require("PULSAR_TOPIC_AND_CLUSTER_REQUIRED".equals(reserved.getMessage()),"The topic name is the only invalid setting");
        }
        String requestId="ratis_pulsar_ordinary_reserved";
        var payload=Map.of("config",ordinary,"ownerNodeId","c");
        var response=http.send(consoleRequest(endpoint+"/api/tasks",token,"POST",payload,requestId),
                HttpResponse.BodyHandlers.ofString());
        var receipt=Codec.JSON.readTree(response.body());
        if(response.statusCode()==202)
            receipt=awaitRatisCommand(http,endpoint+"/api/tasks/"+ordinary.pipelineId+"/control-commands/"+requestId,
                    token,"REJECTED");
        else require(response.statusCode()==400,"Invalid ordinary Pulsar configuration is refused");
        require(!receipt.path("code").asText().isBlank(),
                "The Ratis entry explains why the ordinary configuration could not claim a reserved name");
    }

    private static PipelineConfig.Target brokerAlias(PipelineConfig.Target target)throws Exception{
        var alias=Codec.decode(Codec.encode(target),PipelineConfig.Target.class);
        if("PULSAR".equals(target.productId())&&target.messaging.legacyBrokerOption("pulsarDedicatedTopic").asBoolean()){
            alias.messaging.adminUrl=localhostAlias(target.messaging.adminUrl);
            return alias;
        }
        if("ROCKETMQ".equals(target.productId())){
            var endpoint=URI.create(target.url);
            require("rocketnamesrv".equals(endpoint.getHost()),"The disposable RocketMQ nameserver has two names");
            alias.url=new URI(endpoint.getScheme(),null,"rocketnamesrv-alt",endpoint.getPort(),null,null,null).toString();
        }else alias.url=localhostAlias(target.url);
        if("ACTIVEMQ_CLASSIC".equals(target.productId()))alias.messaging.adminUrl=localhostAlias(target.messaging.adminUrl);
        return alias;
    }

    private static String localhostAlias(String url)throws Exception{
        var direct=URI.create(url);
        require("127.0.0.1".equals(direct.getHost()),"The disposable broker accepts 127.0.0.1 and localhost");
        return new URI(direct.getScheme(),null,"localhost",direct.getPort(),direct.getPath(),null,null).toString();
    }

    private static void requireRatisRedisCollision(HttpClient http,String endpoint,String token,PipelineConfig before,
                                                   PipelineConfig after,String phase)throws Exception{
        var config=(com.fasterxml.jackson.databind.node.ObjectNode)Codec.JSON.valueToTree(before);
        String task="competing-redis-"+phase,request="ratis_redis_collision_"+phase;
        config.put("pipelineId",task);
        ((com.fasterxml.jackson.databind.node.ObjectNode)config.get("source")).put("serverId",before.source.serverId+1);
        ((com.fasterxml.jackson.databind.node.ArrayNode)config.get("targets")).removeAll().add(Codec.JSON.valueToTree(after.targets.getLast()));
        consoleJson(http,endpoint+"/api/tasks",token,"POST",Map.of("config",config,"ownerNodeId","c"),request,202);
        String path=endpoint+"/api/tasks/"+task+"/control-commands/"+request;
        var rejected=awaitRatisCommand(http,path,token,"REJECTED");
        require("DESTINATION_OVERLAP".equals(rejected.path("code").asText()),"Another node cannot use the claimed Redis stream "+phase);
    }

    private static com.fasterxml.jackson.databind.JsonNode awaitRatisCommand(HttpClient http,String url,String token,String phase)throws Exception{
        long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(25);
        String latest="";
        do{
            var response=http.send(consoleRequest(url,token,"GET",null,null),HttpResponse.BodyHandlers.ofString());
            if(response.statusCode()==200){
                var result=Codec.JSON.readTree(response.body());
                String observed=result.path("phase").asText();
                if(phase.equals(observed))return result;
                require(!List.of("FAILED","REJECTED","SUCCEEDED","UNKNOWN").contains(observed),"Unexpected Ratis result "+result);
                latest=observed;
            }
            Thread.sleep(80);
        }while(System.nanoTime()<deadline);
        throw new AssertionError("Expected Ratis command phase "+phase+", last phase "+latest);
    }

    private static com.fasterxml.jackson.databind.JsonNode awaitRatisOwnerConfiguration(HttpClient http,String url,String token)throws Exception{
        long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(25);
        int lastStatus;
        do{
            var response=http.send(consoleRequest(url,token,"GET",null,null),HttpResponse.BodyHandlers.ofString());
            lastStatus=response.statusCode();
            if(lastStatus==200)return Codec.JSON.readTree(response.body());
            Thread.sleep(100);
        }while(System.nanoTime()<deadline);
        throw new AssertionError("The Ratis owner did not publish its configuration, HTTP "+lastStatus);
    }

    private static void awaitRatisReadiness(HttpClient http,List<String> nodes)throws Exception{
        long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(25);
        do{
            boolean ready=true;
            for(String node:nodes){
                var response=http.send(HttpRequest.newBuilder(URI.create(node+"/readyz")).timeout(Duration.ofSeconds(8)).GET().build(),
                        HttpResponse.BodyHandlers.discarding());
                if(response.statusCode()!=200){ready=false;break;}
            }
            if(ready)return;
            Thread.sleep(100);
        }while(System.nanoTime()<deadline);
        throw new AssertionError("The three Ratis HTTP endpoints did not become ready");
    }

    private static void waitForFingerprint(java.sql.Statement sql,String fingerprint)throws Exception{
        waitForFingerprint(sql,fingerprint,15);
    }

    private static void waitForFingerprint(java.sql.Statement sql,String fingerprint,int seconds)throws Exception{
        long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(seconds);
        do{
            try(var result=sql.executeQuery("SELECT fingerprint FROM sync_log.rm_job")){
                if(result.next()&&fingerprint.equals(result.getString(1)))return;
            }
            Thread.sleep(30);
        }while(System.nanoTime()<deadline);
        throw new AssertionError("PostgreSQL target addition did not commit");
    }

    private static com.fasterxml.jackson.databind.JsonNode consoleJson(HttpClient http,String url,String token,String method,
                                                                      Object body,String requestId,int expected)throws Exception{
        var response=http.send(consoleRequest(url,token,method,body,requestId),HttpResponse.BodyHandlers.ofString());
        require(response.statusCode()==expected,"Unexpected console status "+response.statusCode()+": "+response.body());
        return Codec.JSON.readTree(response.body());
    }

    private static HttpRequest consoleRequest(String url,String token,String method,Object body,String requestId){
        long timeout=body instanceof Map<?,?> fields&&fields.get("config") instanceof com.fasterxml.jackson.databind.JsonNode document
                &&document.findPath("rabbitOfflineOwnerNode").isTextual()?30:8;
        var request=HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(timeout)).header("Authorization","Bearer "+token);
        if(requestId!=null)request.header("X-Request-ID",requestId);
        return body==null?request.GET().build():request.header("Content-Type","application/json")
                .method(method,HttpRequest.BodyPublishers.ofString(Codec.encode(body))).build();
    }

    private static void waitForConsoleJournalRead(java.sql.Statement sql)throws Exception{
        long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(3);
        do{
            try(var result=sql.executeQuery("""
                    SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_locks
                    WHERE relation='sync_log.rm_job'::regclass AND NOT granted)
                    """)){
                if(result.next()&&result.getBoolean(1))return;
            }
            Thread.sleep(20);
        }while(System.nanoTime()<deadline);
        throw new AssertionError("Console review did not wait for the fixture journal lock");
    }

    private static String runReviewCli(java.nio.file.Path original,java.nio.file.Path candidate)throws Exception{
        return runCli("review-add-target",original.toString(),candidate.toString());
    }

    private static String runCli(String... arguments)throws Exception{
        var bytes=new ByteArrayOutputStream();
        PrintStream prior=System.out;
        try(var output=new PrintStream(bytes,true,StandardCharsets.UTF_8)){
            System.setOut(output);
            Main.main(arguments);
        }finally{
            System.setOut(prior);
        }
        return bytes.toString(StandardCharsets.UTF_8);
    }

    private static void checkClassicAdditionCli(PipelineConfig before,PipelineConfig after)throws Exception{
        var directory=Files.createTempDirectory("classic-offline-addition-");
        var original=directory.resolve("original.yml");
        var candidate=directory.resolve("candidate.yml");
        try{
            Files.writeString(original,Codec.encode(before));
            Files.writeString(candidate,Codec.encode(after));
            var applied=Codec.JSON.readTree(runCli("add-target",original.toString(),candidate.toString(),"--confirm-offline"));
            require("TARGET_ADDITION_APPLIED".equals(applied.path("code").textValue())
                    &&applied.path("startSequence").asLong()==1,"Classic public CLI applies only at the confirmed durable cut");
            require(!applied.toString().contains(after.targets.getLast().password),"The CLI result is redacted");
        }finally{
            Files.deleteIfExists(original);
            Files.deleteIfExists(candidate);
            Files.delete(directory);
        }
    }

    private static void requireReview(PipelineConfig before,PipelineConfig after,ReviewStatus status,String code,Long sequence){
        var review=OfflineTargetAddition.review(before,after);
        require(review.status()==status&&code.equals(review.code())&&java.util.Objects.equals(sequence,review.observedStartSequence())
                &&review.nextAction()!=null&&!review.nextAction().isBlank(),"Unexpected target addition review "+review);
    }

    private static PipelineConfig config(String[] arguments,String messageProduct){
        var config=new PipelineConfig();
        config.pipelineId="existing-target-addition";
        config.source.clusterId="fixture-source";
        config.source.username="fixture-reader";
        config.databases.add("origin");
        config.journal.mode="EXTERNAL";
        config.journal.url=arguments[0];
        config.journal.username=arguments[1];
        config.journal.password=System.getenv("TARGET_ADDITION_POSTGRES_PASSWORD");
        var original=new PipelineConfig.Target();
        original.id="pg";
        original.product=TargetProduct.fromName("POSTGRESQL");
        original.url=config.journal.url;
        original.username=config.journal.username;
        original.password=config.journal.password;
        original.metadataSchema="profile_control";
        original.mappings.put("origin","profile_data");
        config.targets.add(original);
        if(messageProduct!=null){
            var added=new PipelineConfig.Target();
            boolean jetStream = arguments.length == 5 && arguments[4].contains("nats");
            added.id=switch (messageProduct) {
                case "KAFKA" -> "kafka";
                case "ACTIVEMQ_ARTEMIS" -> "artemis";
                case "ACTIVEMQ_CLASSIC" -> "classic";
                case "PROVIDED_LEGACY_MESSAGE" -> jetStream ? "nats" : "redis";
                case "PULSAR" -> "pulsar";
                case "ROCKETMQ" -> "rocket";
                default -> "redis";
            };
            added.setProductId("PROVIDED_LEGACY_MESSAGE".equals(messageProduct)
                    ? (jetStream ? "NATS_JETSTREAM" : "REDIS_STREAMS") : messageProduct);
            added.url=arguments[2];
            added.messaging=new PipelineConfig.Messaging();
            if("KAFKA".equals(messageProduct)){
                added.messaging.topic=arguments[3];
                added.messaging.replicas=1;
                if(arguments.length==5&&Set.of("ratis-kafka-fixed-readiness","ratis-kafka-fixed-append").contains(arguments[4])){
                    added.messaging.securityProtocol="SASL_SSL";
                    added.messaging.saslMechanism="SCRAM-SHA-512";
                    added.username=System.getenv("TARGET_ADDITION_KAFKA_USERNAME");
                    added.password=System.getenv("TARGET_ADDITION_KAFKA_PASSWORD");
                }
            }else if("PULSAR".equals(messageProduct)){
                added.messaging.topic="persistent://public/default/"+arguments[3];
                added.messaging.cluster="standalone";
                added.messaging.adminUrl=System.getenv("TARGET_ADDITION_PULSAR_ADMIN_URL");
                added.messaging.replicas=1;
                added.messaging.setLegacyBrokerOption("pulsarDedicatedTopic",io.github.rivomesh.cdc.Codec.JSON.valueToTree(arguments.length==5&&"ratis-pulsar-managed".equals(arguments[4])));
            }else if("ROCKETMQ".equals(messageProduct)){
                added.messaging.topic=arguments[3];
                added.messaging.cluster="RivomeshTest";
                added.messaging.broker="rivomesh-broker";
                added.messaging.replicas=1;
            }else{
                added.messaging.stream=arguments[3];
                if ("ACTIVEMQ_ARTEMIS".equals(messageProduct)) {
                    added.username=System.getenv("TARGET_ADDITION_ARTEMIS_USERNAME");
                    added.password=System.getenv("TARGET_ADDITION_ARTEMIS_PASSWORD");
                } else if ("ACTIVEMQ_CLASSIC".equals(messageProduct)) {
                    added.username=System.getenv("TARGET_ADDITION_CLASSIC_USERNAME");
                    added.password=System.getenv("TARGET_ADDITION_CLASSIC_PASSWORD");
                    added.messaging.adminUrl=System.getenv("TARGET_ADDITION_CLASSIC_ADMIN_URL");
                    added.messaging.broker="rivomesh-core";
                } else if (jetStream(added)) {
                    added.messaging.token=System.getenv("TARGET_ADDITION_NATS_TOKEN");
                    if(arguments.length==5&&"ratis-nats-managed".equals(arguments[4]))added.messaging.stream="_rmjs_"+arguments[3];
                } else {
                    added.password=System.getenv("TARGET_ADDITION_REDIS_PASSWORD");
                }
            }
            added.syncMode=PipelineConfig.SyncMode.INCREMENTAL_ONLY;
            added.mappings.put("origin", jetStream(added)
                    ? (added.messaging.stream.startsWith("_rmjs_")?"_rmjs_data_":"events_")
                        +arguments[3].replace('-', '_') : "events");
            config.targets.add(added);
        }
        config.validate();
        return config;
    }

    private static void prepare(JdbcJournal journal,Journal.Lease lease,SinkAdapter sink,TableSchema table,
                                Journal.SnapshotState snapshot)throws Exception{
        SnapshotDispatcher.prepare(journal,lease,sink,List.of(table),Map.of(table.id,snapshot),()->{},new SubscriberFailure());
    }

    private static SinkAdapter openMessages(PipelineConfig config, PipelineConfig.Target target,
                                            JdbcJournal journal, Journal.Lease lease)throws Exception{
        var subscription=journal.subscriptions().stream().filter(sub->target.id.equals(sub.id)).findFirst().orElseThrow();
        return PipelineSinks.open(config,target,GENERATION,journal,lease,subscription.acknowledged);
    }

    private static void prepareMessages(Journal.Lease lease,SinkAdapter sink,TableSchema table)throws Exception{
        SnapshotDispatcher.prepareForChanges(lease,sink,List.of(table),()->{},new SubscriberFailure());
    }

    private static FanoutDispatcher dispatcher(JdbcJournal journal,Journal.Lease lease,SinkAdapter sink,TableSchema table,
                                               Journal.SnapshotState snapshot,SourcePosition start){
        return new FanoutDispatcher(journal,lease,List.of(sink),Map.of(table.id,table),
                record->journal.normalize(lease,record,Map.of(table.id,table),Map.of(table.id,snapshot.baseline),
                        (baseline,id)->baseline.equals(position(1))&&id.equals(SOURCE+":1")),
                start==null?null:position->MysqlCdcSource.coversRetainedPosition(start,position));
    }

    private static boolean jetStream(PipelineConfig.Target target) {
        return "NATS_JETSTREAM".equals(target.productId());
    }

    private static List<String> messageIds(PipelineConfig.Target target)throws Exception{
        if ("KAFKA".equals(target.productId())) return kafkaMessageIds(target);
        if ("ACTIVEMQ_ARTEMIS".equals(target.productId())) return artemisMessageIds(target);
        if ("ACTIVEMQ_CLASSIC".equals(target.productId())) return classicMessageIds(target);
        if (jetStream(target)) return natsMessageIds(target);
        if ("PULSAR".equals(target.productId())) return pulsarMessageIds(target);
        if ("ROCKETMQ".equals(target.productId())) return rocketMessageIds(target);
        URI endpoint=URI.create(target.url);
        try(var client=new Jedis(endpoint.getHost(),endpoint.getPort())){
            client.auth(target.password);
            return client.xrange(target.messaging.stream,StreamEntryID.MINIMUM_ID,StreamEntryID.MAXIMUM_ID).stream()
                    .map(entry->eventId(Codec.decode(entry.getFields().get("body"),MessageEvent.class))).toList();
        }
    }

    private static List<String> kafkaMessageIds(PipelineConfig.Target target) {
        try (var consumer = new KafkaConsumer<>(Map.of("bootstrap.servers", URI.create(target.url).getAuthority(),
                "enable.auto.commit", false, "allow.auto.create.topics", false, "request.timeout.ms", 5000,
                "default.api.timeout.ms", 10000), new StringDeserializer(), new ByteArrayDeserializer())) {
            var partition = new TopicPartition(target.messaging.topic, 0);
            var partitions = List.of(partition);
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            long end = consumer.endOffsets(partitions).get(partition);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            var events = new ArrayList<String>();
            while (consumer.position(partition) < end && System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(250))) {
                    if (record.offset() < end) {
                        var body = new String(record.value(), StandardCharsets.UTF_8);
                        events.add(eventId(Codec.decode(body, MessageEvent.class)));
                    }
                }
            }
            require(consumer.position(partition) >= end, "Kafka readback reached the confirmed high watermark");
            return List.copyOf(events);
        }
    }

    private static void requireBrokerDestinationAbsent(PipelineConfig.Target target) throws Exception {
        if ("ACTIVEMQ_ARTEMIS".equals(target.productId())) {
            require(artemis(target, (session, queue) -> !session.queueQuery(new SimpleString(queue)).isExists()),
                    "The offline operation and restart after queue loss do not create an Artemis queue");
        }
        if ("ACTIVEMQ_CLASSIC".equals(target.productId())) {
            var admin=classicAdmin(target);
            var queue=classicQueue(target);
            require(!admin.exists(queue)&&!admin.exists(queue+".receipts"),
                    "Offline configuration does not create either Classic queue");
        }
        if (jetStream(target)) {
            try (var connection = nats(target)) {
                require(!connection.jetStreamManagement().getStreamNames().contains(target.messaging.stream),
                        "The offline operation and restart after stream loss do not create a JetStream stream");
            }
        }
        if ("PULSAR".equals(target.productId())) {
            try(var admin=pulsarAdmin(target)){
                require(!admin.topics().getList("public/default").contains(pulsarTopic(target,binding(target))),
                        "Offline configuration and post-loss restart leave the Pulsar topic absent");
            }
        }
        if ("ROCKETMQ".equals(target.productId())){
            rocketBroker(target,(api,master,queue)->{
                try{
                    api.getTopicConfig(master,queue.getTopic(),5000);
                    throw new AssertionError("The offline operation must leave the RocketMQ topic absent");
                }catch(org.apache.rocketmq.client.exception.MQBrokerException missing){
                    require(missing.getResponseCode()==org.apache.rocketmq.remoting.protocol.ResponseCode.TOPIC_NOT_EXIST,
                            "Native RocketMQ did not prove topic absence");
                }
                return null;
            });
        }
        if (!"KAFKA".equals(target.productId())) return;
        try (var admin = Admin.create(Map.of("bootstrap.servers", URI.create(target.url).getAuthority()))) {
            require(!admin.listTopics().names().get(10, TimeUnit.SECONDS).contains(target.messaging.topic),
                    "Kafka topic remains absent during the offline operation");
        }
    }

    private static boolean requiresNativeProgress(PipelineConfig.Target target) {
        var product = target.productId();
        return "ACTIVEMQ_ARTEMIS".equals(product) || jetStream(target)
                || "ACTIVEMQ_CLASSIC".equals(product) || "PULSAR".equals(product) || "ROCKETMQ".equals(product);
    }

    private static void pinDestinationBeforeFirstMessage(PipelineConfig config, PipelineConfig.Target target,
                                                         JdbcJournal journal, Journal.Lease lease) throws Exception {
        long until=System.nanoTime()+TimeUnit.SECONDS.toNanos(18);
        do{
            try (var messages = openMessages(config, target, journal, lease)) {
                messages.activate(lease.epoch);
                var oversized = table();
                oversized.properties.put("fixture", "x".repeat(target.messaging.maxMessageBytes));
                try{
                    messages.prepare(lease.epoch,oversized);
                    throw new AssertionError("Oversized preparation unexpectedly published");
                }catch(IllegalStateException rejected){
                    require("MESSAGE_TOO_LARGE".equals(rejected.getMessage()),"Expected oversized first message, got "+rejected.getMessage());
                }
                var events="PULSAR".equals(target.productId())
                        ?pulsarMessageIds(target,MessagePublishers.binding(config.pipelineId,target.id,GENERATION))
                        :messageIds(target);
                require(events.isEmpty(), "No data publication is durable before the first send");
                return;
            }catch(SyncFailure pending){
                if(!Set.of("PULSAR_POLICY_PROPAGATION_PENDING","ROCKETMQ_MANIFEST_DISPATCH_PENDING").contains(pending.code)
                        &&!("PULSAR".equals(target.productId())&&target.messaging.legacyBrokerOption("pulsarDedicatedTopic").asBoolean()
                        &&"PULSAR_ADMIN_TIMEOUT".equals(pending.code)))throw pending;
                Thread.sleep(150);
            }
        }while(System.nanoTime()<until);
        throw new AssertionError("Native destination did not become ready within the disposable fixture budget");
    }

    private static void rejectLostNativeProgress(PipelineConfig config, PipelineConfig.Target target,
                                                 TableSchema table) throws Exception {
        var events = messageIds(target);
        try (var connection = JdbcConnections.open(PipelineConfig.driver(TargetProduct.fromName("POSTGRESQL")),
                config.journal.url, config.journal.username, config.journal.password);
             var statement = connection.prepareStatement("DELETE FROM sync_log.rm_publication_transport"
                     + " WHERE pipeline_id=? AND subscription_id=?")) {
            statement.setString(1, config.pipelineId);
            statement.setString(2, target.id);
            require(statement.executeUpdate() == 1, "A confirmed native transport receipt existed before fault injection");
        }
        try (var journal = new JdbcJournal(config.existingJournalSettings())) {
            var lease = journal.claim("missing-native-progress-worker", 30000);
            try (var messages = openMessages(config, target, journal, lease)) {
                messages.activate(lease.epoch);
                refuses("PUBLICATION_TRANSPORT_UPGRADE_REQUIRES_PLAN", () -> messages.prepare(lease.epoch, table));
            }
            journal.release(lease);
        }
        require(events.equals(messageIds(target)), "Missing native progress cannot append or recreate the destination");
    }

    private static void deleteBrokerDestination(PipelineConfig.Target target) throws Exception {
        if (jetStream(target)) {
            try (var connection = nats(target)) {
                require(connection.jetStreamManagement().deleteStream(target.messaging.stream), "Fixture stream was removed");
            }
        } else if("PULSAR".equals(target.productId())){
            try(var admin=pulsarAdmin(target)){admin.topics().delete(target.messaging.topic,true);}
        } else if("ROCKETMQ".equals(target.productId())){
            rocketBroker(target,(api,master,queue)->{api.deleteTopicInBroker(master,queue.getTopic(),5000);return null;});
        } else if("ACTIVEMQ_CLASSIC".equals(target.productId())) {
            removeClassicQueue(target,classicQueue(target)+".receipts");
        } else {
            artemis(target, (session, queue) -> {
                session.deleteQueue(queue);
                return null;
            });
        }
    }

    private static PulsarAdmin pulsarAdmin(PipelineConfig.Target target)throws Exception{
        return PulsarAdmin.builder().serviceHttpUrl(target.messaging.adminUrl)
                .connectionTimeout(3,TimeUnit.SECONDS)
                .requestTimeout(target.messaging.legacyBrokerOption("pulsarDedicatedTopic").asBoolean()?12:5,TimeUnit.SECONDS).build();
    }

    private static List<String> pulsarMessageIds(PipelineConfig.Target target)throws Exception{
        return pulsarMessageIds(target,binding(target));
    }

    private static String pulsarTopic(PipelineConfig.Target target,String ownerBinding){
        return target.messaging.legacyBrokerOption("pulsarDedicatedTopic").asBoolean()
                ?io.github.rivomesh.transport.pulsar.PulsarTransport.Settings.dedicatedTopic(target.messaging.topic,ownerBinding)
                :target.messaging.topic;
    }

    private static List<String> pulsarMessageIds(PipelineConfig.Target target,String ownerBinding)throws Exception{
        var name=pulsarTopic(target,ownerBinding);
        try(var admin=pulsarAdmin(target);
            var client=PulsarClient.builder().serviceUrl(target.url).operationTimeout(5,TimeUnit.SECONDS)
                    .ioThreads(1).listenerThreads(1).build()){
            var terminal=(MessageIdAdv)admin.topics().getLastMessageId(name);
            if(terminal.getEntryId()<0)return List.of();
            var events=new ArrayList<String>();
            try(var reader=client.newReader(Schema.BYTES).topic(name).startMessageId(MessageId.earliest).create()){
                for(int i=0;i<32;i++){
                    var received=reader.readNext(5,TimeUnit.SECONDS);
                    require(received!=null,"Pulsar returned all durable ledger entries");
                    var event=Codec.decode(new String(received.getData(),StandardCharsets.UTF_8),MessageEvent.class);
                    require(event.id.equals(received.getProperty("rivomesh_event_id")),"Pulsar confirms native event identity");
                    events.add(eventId(event));
                    if(received.getMessageId().equals(terminal))return List.copyOf(events);
                }
            }
            throw new AssertionError("Pulsar fixture did not reach the settled native high-water mark");
        }
    }

    private static void verifyExclusivePulsarProducer(PipelineConfig.Target target)throws Exception{
        try(var outsider=PulsarClient.builder().serviceUrl(target.url).operationTimeout(3,TimeUnit.SECONDS)
                .ioThreads(1).listenerThreads(1).build()){
            try(var rejected=outsider.newProducer(Schema.BYTES).topic(pulsarTopic(target,binding(target))).create()){
                throw new AssertionError("A second broker producer obtained the bound topic");
            }catch(PulsarClientException.ProducerBusyException expected){
                // The native broker, independently of Ratis, refuses a competing publisher while held.
            }
        }
    }

    private static void checkPulsarAliasIsolation(PipelineConfig.Target primary,PipelineConfig rival)throws Exception{
        var peer=rival.targets.getFirst();
        var first=binding(primary);
        var second=MessagePublishers.binding(rival.pipelineId,peer.id,GENERATION);
        var original=pulsarMessageIds(primary,first);
        require(primary.messaging.topic.equals(peer.messaging.topic)&&!primary.messaging.adminUrl.equals(peer.messaging.adminUrl)
                        &&original.equals(pulsarMessageIds(peer,first))
                        &&!pulsarTopic(primary,first).equals(pulsarTopic(peer,second)),
                "Registered tasks through either Admin alias resolve the same broker and distinct physical topics");
        try(var journal=new JdbcJournal(rival.journalSettings())){
            journal.initialize(rival.fingerprint(),GENERATION,rival.subscribers());
            var lease=journal.claim("pulsar-rival-worker",30000);
            try{
                var schema=table();
                journal.saveSchema(lease,schema);
                journal.baseline(lease,position(1));
                pinDestinationBeforeFirstMessage(rival,peer,journal,lease);
                try(var messages=openMessages(rival,peer,journal,lease)){
                    prepareMessages(lease,messages,schema);
                }
            }finally{
                journal.release(lease);
            }
        }
        require(pulsarMessageIds(peer,second).equals(List.of("SCHEMA"))
                        &&pulsarMessageIds(primary,first).equals(original),
                "Each admitted task owns its own native topic and receipt");
    }

    private static void prepareOrdinaryPulsar(PipelineConfig.Target target,boolean retainedHistory)throws Exception{
        long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(18);
        do{
            try(var publisher=MessagePublishers.open(target,binding(target))){
                publisher.prepare(Set.of("events"));
                if(retainedHistory){
                    var message=new ConfirmedPublisher.Message();
                    message.destination="events.fixture";
                    message.id="already-published-before-introduction";
                    message.body=new byte[]{1};
                    publisher.publish(List.of(message));
                }
                return;
            }catch(SyncFailure pending){
                if(!"PULSAR_POLICY_PROPAGATION_PENDING".equals(pending.code))throw pending;
                Thread.sleep(150);
            }
        }while(System.nanoTime()<deadline);
        throw new AssertionError("The earlier ordinary Pulsar topic did not finish provisioning");
    }

    private static void setPulsarFixtureNonce(PipelineConfig.Target target)throws Exception{
        try(var admin=pulsarAdmin(target)){
            var properties=new LinkedHashMap<>(admin.topics().getProperties(target.messaging.topic));
            properties.put(io.github.rivomesh.transport.pulsar.PulsarTransport.OFFLINE_INSTANCE,java.util.UUID.randomUUID().toString());
            admin.topics().updateProperties(target.messaging.topic,properties);
        }
    }

    private static RocketTransport.Settings rocketSettings(PipelineConfig.Target target){
        var settings=new RocketTransport.Settings();
        settings.nameservers=URI.create(target.url).getAuthority();
        settings.cluster=target.messaging.cluster;
        settings.broker=target.messaging.broker;
        settings.topicPrefix=target.messaging.topic;
        settings.requestTimeoutMillis=target.messaging.requestTimeoutMillis;
        return settings;
    }

    private static String prepareRocketManifest(PipelineConfig.Target target)throws Exception{
        long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(12);
        while(true){
            try(var transport=new RocketTransport(rocketSettings(target),binding(target))){
                transport.prepareOfflineStart();
                break;
            }catch(RocketTransport.Failure pending){
                if(!pending.retryable||System.nanoTime()>=deadline)throw pending;
                Thread.sleep(100);
            }
        }
        var records=rocketRecords(target);
        require(records.size()==1&&records.getFirst().getQueueOffset()==0,"A lone native RocketMQ manifest is retained before the first send");
        String nonce=records.getFirst().getUserProperty("rivomesh_offline_instance");
        require(nonce!=null&&nonce.equals(records.getFirst().getUserProperty("rivomesh_event_id")),"The physical marker carries recovered native identity");
        return nonce;
    }

    private static void requireRocketHistoryRejected(PipelineConfig config,PipelineConfig.Target target,
                                                      JdbcJournal journal,Journal.Lease lease,TableSchema table)throws Exception{
        try(var ordinary=new RocketTransport(rocketSettings(target),binding(target))){
            ordinary.prepare(true);
            try(var messages=openMessages(config,target,journal,lease)){
                messages.activate(lease.epoch);
                refuses("ROCKETMQ_OFFLINE_TOPIC_REQUIRES_PLAN",()->messages.prepare(lease.epoch,table));
            }
            var event=new RocketTransport.Publication();
            event.id="fixture-older-rocket-event";
            event.channel="events.old";
            event.body="earlier history".getBytes(StandardCharsets.UTF_8);
            ordinary.publish(List.of(event));
        }
        require(rocketRecords(target).size()==2,"Earlier owned history is native and retained");
        try(var messages=openMessages(config,target,journal,lease)){
            messages.activate(lease.epoch);
            refuses("ROCKETMQ_OFFLINE_START_REQUIRES_EMPTY_TOPIC",()->messages.prepare(lease.epoch,table));
        }
        require(rocketRecords(target).size()==2&&journal.subscriptions().stream()
                .anyMatch(s->target.id.equals(s.id)&&s.acknowledged==1),"Previous RocketMQ history and the introduced cut are unchanged");
    }

    private static List<String> rocketMessageIds(PipelineConfig.Target target)throws Exception{
        return rocketMessageIds(target,binding(target));
    }

    private static List<String> rocketMessageIds(PipelineConfig.Target target,String publicationBinding)throws Exception{
        var result=new ArrayList<String>();
        for(var record:rocketRecords(target,publicationBinding)){
            if(record.getQueueOffset()==0){
                require(publicationBinding.equals(record.getUserProperty("rivomesh_publication_manifest")),"First entry is the native ownership marker");
                continue;
            }
            var event=Codec.decode(new String(record.getBody(),StandardCharsets.UTF_8),MessageEvent.class);
            require(event.id.equals(record.getUserProperty("rivomesh_event_id")),"Native RocketMQ event ID matches its envelope");
            result.add(eventId(event));
        }
        return List.copyOf(result);
    }

    private static List<MessageExt> rocketRecords(PipelineConfig.Target target)throws Exception{
        return rocketRecords(target,binding(target));
    }

    private static List<MessageExt> rocketRecords(PipelineConfig.Target target,String publicationBinding)throws Exception{
        return rocketBroker(target,publicationBinding,(api,master,queue)->{
            var result=new ArrayList<MessageExt>();
            long end=api.getMaxOffset(master,queue,5000);
            require(end>=1&&end<=32,"Test topic retains a bounded native range");
            long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(12);
            while(result.size()<end){
                var header=new PullMessageRequestHeader();
                header.setConsumerGroup(MixAll.TOOLS_CONSUMER_GROUP);
                header.setTopic(queue.getTopic());header.setQueueId(0);header.setQueueOffset((long)result.size());
                header.setMaxMsgNums((int)(end-result.size()));header.setSysFlag(PullSysFlag.buildSysFlag(false,false,true,false));
                header.setCommitOffset(0L);header.setSuspendTimeoutMillis(0L);header.setSubscription("*");
                header.setSubVersion(0L);header.setExpressionType("TAG");
                var pulled=api.pullMessage(master,header,5000,CommunicationMode.SYNC,null);
                require(pulled.getMinOffset()==0,"Native RocketMQ manifest and event prefix remain retained");
                if(pulled.getPullStatus()==PullStatus.FOUND){
                    for(var message:MessageDecoder.decodes(java.nio.ByteBuffer.wrap(((PullResultExt)pulled).getMessageBinary()))){
                        require(message.getQueueOffset()==result.size()&&message.getQueueOffset()<end,"Native RocketMQ delivery order and offsets match");
                        result.add(message);
                    }
                }
                require(System.nanoTime()<deadline,"RocketMQ fixture readback did not reach its native high-water mark");
                if(result.size()<end)Thread.sleep(100);
            }
            return result;
        });
    }

    @FunctionalInterface private interface RocketBroker<T>{T use(MQClientAPIImpl api,String master,MessageQueue queue)throws Exception;}

    private static <T> T rocketBroker(PipelineConfig.Target target,RocketBroker<T> command)throws Exception{
        return rocketBroker(target,binding(target),command);
    }

    private static <T> T rocketBroker(PipelineConfig.Target target,String publicationBinding,RocketBroker<T> command)throws Exception{
        var inspector=new DefaultMQProducer("inspect_"+java.util.UUID.randomUUID().toString().replace("-",""));
        inspector.setNamesrvAddr(URI.create(target.url).getAuthority());inspector.setVipChannelEnabled(false);
        inspector.start();
        try{
            var api=inspector.getDefaultMQProducerImpl().getMqClientFactory().getMQClientAPIImpl();
            String master=api.getBrokerClusterInfo(5000).getBrokerAddrTable().get(target.messaging.broker).getBrokerAddrs().get(0L);
            String topic=RocketTransport.physicalTopic(target.messaging.topic,publicationBinding);
            return command.use(api,master,new MessageQueue(topic,target.messaging.broker,0));
        }finally{inspector.shutdown();}
    }

    private static void checkRocketAliasIsolation(PipelineConfig.Target primary,PipelineConfig rival)throws Exception{
        var alias=rival.targets.getFirst();
        String primaryBinding=binding(primary);
        String rivalBinding=MessagePublishers.binding(rival.pipelineId,alias.id,GENERATION);
        var original=rocketRecords(primary,primaryBinding);
        var throughAlias=rocketRecords(alias,primaryBinding);
        require(primary.messaging.topic.equals(alias.messaging.topic)&&!primary.url.equals(alias.url)
                        &&original.getFirst().getCommitLogOffset()==throughAlias.getFirst().getCommitLogOffset()
                        &&rocketMessageIds(primary).equals(rocketMessageIds(alias,primaryBinding)),
                "Both nameservers reach the same native broker and existing topic");
        require(!RocketTransport.physicalTopic(primary.messaging.topic,primaryBinding)
                        .equals(RocketTransport.physicalTopic(alias.messaging.topic,rivalBinding)),
                "The two admitted tasks derive distinct physical topic names");
        try(var journal=new JdbcJournal(rival.journalSettings())){
            journal.initialize(rival.fingerprint(),GENERATION,rival.subscribers());
            var lease=journal.claim("rocket-alias-rival",30000);
            var schema=table();
            journal.saveSchema(lease,schema);
            journal.baseline(lease,position(1));
            try(var messages=openMessages(rival,alias,journal,lease)){
                prepareMessages(lease,messages,schema);
            }finally{
                journal.release(lease);
            }
        }
        require(rocketMessageIds(alias,rivalBinding).equals(List.of("SCHEMA"))
                        &&rocketRecords(primary,primaryBinding).stream().map(MessageExt::getCommitLogOffset).toList()
                        .equals(original.stream().map(MessageExt::getCommitLogOffset).toList()),
                "The ordinary rival publishes only into its own topic and cannot change the original records");
    }

    private static void nativeRestartStage(String broker,String phase)throws Exception{
        var control=Path.of(System.getenv("TARGET_ADDITION_"+broker+"_RESTART_DIR"));
        Files.writeString(control.resolve(phase+"-request"),"requested");
        long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(Set.of("ROCKET","PULSAR","KAFKA").contains(broker)?85:28);
        var reply=control.resolve(phase+"-completed");
        while(!Files.exists(reply)&&System.nanoTime()<deadline)Thread.sleep(80);
        require(Files.exists(reply)&&"confirmed".equals(Files.readString(reply)),"The fixture confirmed native "+broker+" "+phase);
    }

    private static ClassicAdminClient classicAdmin(PipelineConfig.Target target)throws Exception{
        return new ClassicAdminClient(target.messaging.adminUrl,target.username,target.password,target.messaging.broker,
                target.messaging.connectTimeoutMillis,target.messaging.requestTimeoutMillis);
    }

    private static String classicQueue(PipelineConfig.Target target){
        return ClassicTransport.physicalQueue(target.messaging.stream,binding(target));
    }

    private static List<String> classicMessageIds(PipelineConfig.Target target)throws Exception{
        return classicMessageIds(target,binding(target));
    }

    private static List<String> classicMessageIds(PipelineConfig.Target target,String queueBinding)throws Exception{
        var endpoint=URI.create(target.url);
        var factory=new ActiveMQConnectionFactory("tcp://"+endpoint.getAuthority()+"?connectionTimeout=3000&soTimeout=5000");
        factory.setWatchTopicAdvisories(false);
        var queue=ClassicTransport.physicalQueue(target.messaging.stream,queueBinding);
        var admin=classicAdmin(target);
        long expected=admin.count(queue)-1;
        require(expected>=0&&expected<=32,"Bounded Classic browsing with a durable ownership marker");
        var events=new ArrayList<String>();
        var connection=factory.createConnection(target.username,target.password);
        try{
            var session=connection.createSession(false,Session.AUTO_ACKNOWLEDGE);
            var browser=session.createBrowser(session.createQueue(queue),ClassicTransport.EVENT_SELECTOR);
            connection.start();
            var records=browser.getEnumeration();
            while(records.hasMoreElements()){
                var message=(BytesMessage)records.nextElement();
                require(events.size()<32&&message.getBodyLength()<=1_048_576,"Bounded Classic event queue");
                byte[] body=new byte[(int)message.getBodyLength()];
                require(message.readBytes(body)==body.length,"The native event body was read in full");
                var event=Codec.decode(new String(body,StandardCharsets.UTF_8),MessageEvent.class);
                require(event.id.equals(message.getStringProperty("rivomesh_event_id")),"Classic event identity matches");
                events.add(eventId(event));
            }
        }finally{
            connection.close();
        }
        require(events.size()==expected&&admin.count(queue)==expected+1,"Classic browse proves the whole event suffix");
        return List.copyOf(events);
    }

    private static void removeClassicQueue(PipelineConfig.Target target,String name)throws Exception{
        var endpoint=URI.create(target.messaging.adminUrl);
        var authorization=java.util.Base64.getEncoder().encodeToString((target.username+":"+target.password)
                .getBytes(StandardCharsets.UTF_8));
        var request=HttpRequest.newBuilder(endpoint).timeout(Duration.ofSeconds(5))
                .header("Referer",endpoint.getScheme()+"://"+endpoint.getAuthority()+"/")
                .header("Authorization","Basic "+authorization).header("Content-Type","application/json")
                .POST(HttpRequest.BodyPublishers.ofString(Codec.encode(Map.of("type","exec",
                        "mbean","org.apache.activemq:type=Broker,brokerName="+target.messaging.broker,
                        "operation","removeQueue(java.lang.String)","arguments",List.of(name))))).build();
        try(var client=HttpClient.newHttpClient()){
            var response=client.send(request,HttpResponse.BodyHandlers.ofString());
            require(response.statusCode()==200&&Codec.JSON.readTree(response.body()).path("status").asInt()==200
                    &&!classicAdmin(target).exists(name),"Removed the fixture queue before retry");
        }
    }

    private static void requireClassicHistoryRejected(PipelineConfig config,PipelineConfig.Target target,JdbcJournal journal,
                                                        Journal.Lease lease,TableSchema table)throws Exception{
        try(var publisher=MessagePublishers.open(target,binding(target))){
            publisher.prepare(Set.of("events"));
            var event=new ConfirmedPublisher.Message();
            event.destination="events.fixture";event.id="retained-unrelated-event";event.body=new byte[]{1};
            publisher.publish(List.of(event));
        }
        var admin=classicAdmin(target);
        var queue=classicQueue(target);
        require(admin.count(queue)==2&&admin.count(queue+".receipts")==2,"The pre-existing queue pair contains a confirmed event");
        try(var messages=openMessages(config,target,journal,lease)){
            messages.activate(lease.epoch);
            refuses("CLASSIC_OFFLINE_START_REQUIRES_EMPTY_QUEUES",()->messages.prepare(lease.epoch,table));
        }
        require(admin.count(queue)==2&&admin.count(queue+".receipts")==2,"A prior queue pair is left intact");
    }

    private static void requireClassicReplacementRejected(PipelineConfig config,PipelineConfig.Target target,JdbcJournal journal,
                                                            Journal.Lease lease,TableSchema table)throws Exception{
        removeClassicQueue(target,classicQueue(target));
        try(var publisher=MessagePublishers.open(target,binding(target))){
            publisher.prepare(Set.of("events"));
        }
        try(var messages=openMessages(config,target,journal,lease)){
            messages.activate(lease.epoch);
            refuses("BROKER_IDENTITY_CHANGED",()->messages.prepare(lease.epoch,table));
        }
        require(classicMessageIds(target).isEmpty(),"The same-name replacement cannot receive messages");
    }

    private static void requireJetStreamHistoryRejected(PipelineConfig config, PipelineConfig.Target target,
                                                        JdbcJournal journal, Journal.Lease lease, TableSchema table) throws Exception {
        String stream = target.messaging.stream;
        String namespace = target.mappings.get(table.database);
        try (var connection = nats(target)) {
            var management = connection.jetStreamManagement();
            management.addStream(jetStreamConfiguration(target, table));
            require(connection.jetStream().publish(namespace + ".fixture", new byte[]{1}).getSeqno() == 1,
                    "Fixture stream used its first native sequence");
            management.purgeStream(stream);
            var used = management.getStreamInfo(stream).getStreamState();
            require(used.getMsgCount() == 0 && used.getLastSequence() == 1,
                    "A purged stream is empty but retains its previous sequence");
            try (var messages = openMessages(config, target, journal, lease)) {
                messages.activate(lease.epoch);
                refuses("JETSTREAM_OFFLINE_START_REQUIRES_EMPTY_STREAM", () -> messages.prepare(lease.epoch, table));
            }
            require(journal.subscriptions().stream().anyMatch(s -> target.id.equals(s.id) && s.acknowledged == 1),
                    "A used stream cannot move the subscription cut");
            require(management.getStreamInfo(stream).getStreamState().getLastSequence() == 1,
                    "RivoMesh did not publish to the previously used stream");
        }
    }

    private static void requireJetStreamReplacementRejected(PipelineConfig config, PipelineConfig.Target target,
                                                            JdbcJournal journal, Journal.Lease lease, TableSchema table) throws Exception {
        try (var connection = nats(target)) {
            connection.jetStreamManagement().addStream(jetStreamConfiguration(target, table));
        }
        try (var messages = openMessages(config, target, journal, lease)) {
            messages.activate(lease.epoch);
            refuses("BROKER_IDENTITY_CHANGED", () -> messages.prepare(lease.epoch, table));
        }
        require(natsMessageIds(target).isEmpty(), "A same-name replacement with the same binding cannot receive data");
    }

    private static StreamConfiguration jetStreamConfiguration(PipelineConfig.Target target, TableSchema table) {
        return StreamConfiguration.builder().name(target.messaging.stream).description(binding(target))
                .subjects(target.mappings.get(table.database) + ".*").storageType(StorageType.File)
                .retentionPolicy(RetentionPolicy.Limits).discardPolicy(DiscardPolicy.New)
                .replicas(target.messaging.replicas).build();
    }

    private static List<String> natsMessageIds(PipelineConfig.Target target) throws Exception {
        try (var connection = nats(target)) {
            var management = connection.jetStreamManagement();
            String stream = target.messaging.stream;
            var state = management.getStreamInfo(stream).getStreamState();
            require(state.getMsgCount() == state.getLastSequence(), "JetStream retained all contiguous records");
            var events = new ArrayList<String>();
            for (long sequence = 1; sequence <= state.getLastSequence(); sequence++) {
                var message = management.getMessage(stream, sequence);
                require(message.getSeq() == sequence, "JetStream returned the expected native sequence");
                events.add(eventId(Codec.decode(new String(message.getData(), StandardCharsets.UTF_8), MessageEvent.class)));
            }
            return List.copyOf(events);
        }
    }

    private static Connection nats(PipelineConfig.Target target) throws Exception {
        var options = new Options.Builder().server(target.url).maxReconnects(0).connectionTimeout(Duration.ofSeconds(3));
        if (target.messaging.token != null) options.token(target.messaging.token.toCharArray());
        return Nats.connect(options.build());
    }

    private static List<String> artemisMessageIds(PipelineConfig.Target target) throws Exception {
        return artemisMessageIds(target,binding(target));
    }

    private static List<String> artemisMessageIds(PipelineConfig.Target target,String expectedBinding) throws Exception {
        return artemis(target, expectedBinding, (session, queue) -> {
            var count = session.queueQuery(new SimpleString(queue)).getMessageCount();
            require(count > 0, "An Artemis queue must retain its ownership marker");
            var events = new ArrayList<String>();
            try (var browser = session.createConsumer(queue, true)) {
                var marker = browser.receive(3000);
                require(marker != null && expectedBinding.equals(marker.getStringProperty("rivomesh_publication_manifest")),
                        "The first Artemis message is the queue ownership marker");
                for (long index = 1; index < count; index++) {
                    var message = browser.receive(3000);
                    require(message != null, "Artemis returned each confirmed record");
                    var buffer = message.getBodyBuffer();
                    byte[] body = new byte[buffer.readableBytes()];
                    buffer.readBytes(body);
                    events.add(eventId(Codec.decode(new String(body, StandardCharsets.UTF_8), MessageEvent.class)));
                }
            }
            return List.copyOf(events);
        });
    }

    private static String binding(PipelineConfig.Target target) {
        return MessagePublishers.binding("existing-target-addition", target.id, GENERATION);
    }

    private static <T> T artemis(PipelineConfig.Target target, ArtemisAction<T> action) throws Exception {
        return artemis(target,binding(target),action);
    }

    private static <T> T artemis(PipelineConfig.Target target,String queueBinding,ArtemisAction<T> action) throws Exception {
        var endpoint = URI.create(target.url);
        var transport = new TransportConfiguration(NettyConnectorFactory.class.getName(), Map.of(
                "host", endpoint.getHost(), "port", endpoint.getPort(), "useEpoll", false,
                "useKQueue", false, "nioRemotingThreads", 1));
        try (var locator = ActiveMQClient.createServerLocatorWithoutHA(transport)
                .setUseGlobalPools(false).setThreadPoolMaxSize(2).setScheduledThreadPoolMaxSize(1).setCallTimeout(5000);
             var factory = locator.createSessionFactory();
             var session = factory.createSession(target.username, target.password, false, true, true, false, 0)) {
            session.start();
            return action.run(session, ArtemisTransport.physicalQueue(target.messaging.stream, queueBinding));
        }
    }

    private static void checkBrokerAliasIsolation(PipelineConfig.Target added,PipelineConfig rival)throws Exception{
        var target=rival.targets.getFirst();
        var primaryBinding=binding(added);
        var rivalBinding=MessagePublishers.binding(rival.pipelineId,target.id,GENERATION);
        boolean classic="ACTIVEMQ_CLASSIC".equals(added.productId());
        var primaryEvents=classic?classicMessageIds(added,primaryBinding):artemisMessageIds(added,primaryBinding);
        var eventsFromAlias=classic?classicMessageIds(target,primaryBinding):artemisMessageIds(target,primaryBinding);
        require(added.messaging.stream.equals(target.messaging.stream)&&!added.url.equals(target.url)
                        &&primaryEvents.equals(eventsFromAlias),
                "Both aliases resolve to the same existing publication queue");
        var primaryQueue=classic?ClassicTransport.physicalQueue(added.messaging.stream,primaryBinding)
                :ArtemisTransport.physicalQueue(added.messaging.stream,primaryBinding);
        var rivalQueue=classic?ClassicTransport.physicalQueue(target.messaging.stream,rivalBinding)
                :ArtemisTransport.physicalQueue(target.messaging.stream,rivalBinding);
        require(!primaryQueue.equals(rivalQueue),
                "Two admitted task IDs select distinct physical queues under the same prefix");
        long primaryReceipts=classic?classicAdmin(added).count(primaryQueue+".receipts"):0;
        try(var journal=new JdbcJournal(rival.journalSettings())){
            journal.initialize(rival.fingerprint(),GENERATION,rival.subscribers());
            var lease=journal.claim("artemis-rival-worker",30000);
            var schema=table();
            journal.saveSchema(lease,schema);
            journal.baseline(lease,position(1));
            try(var messages=openMessages(rival,target,journal,lease)){
                prepareMessages(lease,messages,schema);
            }finally{
                journal.release(lease);
            }
        }
        var rivalEvents=classic?classicMessageIds(target,rivalBinding):artemisMessageIds(target,rivalBinding);
        var primaryAfter=classic?classicMessageIds(added,primaryBinding):artemisMessageIds(added,primaryBinding);
        require(rivalEvents.equals(List.of("SCHEMA"))&&primaryAfter.equals(primaryEvents),
                "The rival cannot replace or publish into the original queue");
        if(classic){
            var admin=classicAdmin(target);
            require(primaryReceipts>1&&admin.count(primaryQueue+".receipts")==primaryReceipts
                            &&admin.count(rivalQueue+".receipts")==2,
                    "Both Classic receipt queues are also isolated across aliases");
        }
    }

    private static String nativeReceipt(PipelineConfig config,PipelineConfig.Target target)throws Exception{
        try(var connection=JdbcConnections.open(PipelineConfig.driver(TargetProduct.fromName("POSTGRESQL")),
                config.journal.url,config.journal.username,config.journal.password);
            var statement=connection.prepareStatement("SELECT payload FROM sync_log.rm_publication_transport"
                    +" WHERE pipeline_id=? AND subscription_id=?")){
            statement.setString(1,config.pipelineId);
            statement.setString(2,target.id);
            try(var rows=statement.executeQuery()){
                require(rows.next(),"A native broker receipt was stored");
                var receipt=rows.getString(1);
                String prefix=switch(target.productId()){
                    case "ACTIVEMQ_CLASSIC" -> "CLASSIC_RECEIPT_V1:";
                    case "PULSAR" -> "PULSAR_V1:";
                    case "ROCKETMQ" -> "ROCKETMQ_OFFSET_V1:";
                    case "NATS_JETSTREAM" -> "NATS_V1:";
                    case "REDIS_STREAMS" -> "REDIS_V1:";
                    default -> "ARTEMIS_RECORD_V1:";
                };
                require(receipt.startsWith(prefix),"The receipt includes broker-native evidence");
                return receipt;
            }
        }
    }

    /** Launches only the supplied disposable persistent broker instance. */
    private static final class PersistentBroker implements AutoCloseable {
        private final PipelineConfig.Target target;
        private final Path instance;
        private final Path executable;
        private final String command;
        private Process process;

        PersistentBroker(PipelineConfig.Target target){
            this.target=target;
            boolean classic="ACTIVEMQ_CLASSIC".equals(target.productId());
            String setting=classic?"TARGET_ADDITION_CLASSIC_INSTANCE":"TARGET_ADDITION_ARTEMIS_INSTANCE";
            String root=System.getenv(setting);
            require(root!=null&&!root.isBlank(),"Set "+setting+" to a disposable broker instance");
            instance=Path.of(root).toAbsolutePath();
            executable=instance.resolve(classic?"bin/activemq":"bin/artemis");
            command=classic?"console":"run";
            require(Files.isExecutable(executable),"The broker instance must have a runnable executable");
        }

        void start()throws Exception{
            require(!online(),"The disposable broker port is already in use");
            process=new ProcessBuilder(executable.toString(),command)
                    .directory(instance.toFile()).redirectErrorStream(true)
                    .redirectOutput(ProcessBuilder.Redirect.appendTo(instance.resolve("target-addition-broker.log").toFile())).start();
            long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(20);
            Exception last=null;
            while(process.isAlive()&&System.nanoTime()<deadline){
                if(online()){
                    try{
                        if("ACTIVEMQ_CLASSIC".equals(target.productId()))MessagePublishers.check(target);
                        else artemis(target,(session,queue)->session.queueQuery(new SimpleString(queue)));
                        return;
                    }catch(Exception unavailable){
                        last=unavailable;
                    }
                }
                Thread.sleep(100);
            }
            throw new IllegalStateException("The broker did not accept an authenticated session",last);
        }

        boolean online(){
            var endpoint=URI.create(target.url);
            try(var socket=new Socket()){
                socket.connect(new InetSocketAddress(endpoint.getHost(),endpoint.getPort()),250);
                return true;
            }catch(IOException unavailable){
                return false;
            }
        }

        long pid(){
            return process.pid();
        }

        long stop()throws InterruptedException{
            long pid=pid();
            var descendants=process.descendants().toList();
            process.destroyForcibly();
            for(var child:descendants)child.destroyForcibly();
            require(process.waitFor(8,TimeUnit.SECONDS),"The broker process stopped");
            long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(5);
            while(online()&&System.nanoTime()<deadline)Thread.sleep(50);
            require(!online(),"The broker listener closed");
            process=null;
            return pid;
        }

        @Override public void close()throws InterruptedException{
            if(process!=null)stop();
        }
    }

    @FunctionalInterface
    private interface ArtemisAction<T> {
        T run(ClientSession session, String queue) throws Exception;
    }

    private static String eventId(MessageEvent event) {
        require(List.of("SCHEMA", "BEGIN", "ROW", "COMMIT").contains(event.kind), "Unexpected wire record " + event.kind);
        return event.transactionId == null ? event.kind : event.kind + ":" + event.transactionId;
    }

    private static TableSchema table(){
        var table=new TableSchema();
        table.database="origin";
        table.name="items";
        table.id=TableSchema.identity(table.database,"",table.name);
        table.primaryKey.add("id");
        var column=new TableSchema.Column();
        column.name="id";
        column.type=TableSchema.Type.INT64;
        column.nullable=false;
        table.columns.add(column);
        return table;
    }

    private static SourcePosition position(int ordinal){
        return new SourcePosition(1,"MYSQL","fixture-source",Map.of("gtidSet",SOURCE+(ordinal==1?":1":":1-"+ordinal),
                "file","bin.000001","offset",Integer.toString(ordinal),"serverUuid",SOURCE));
    }

    private static SourceTransaction transaction(TableSchema table,int ordinal){
        var transaction=new SourceTransaction();
        transaction.id=SOURCE+":"+ordinal;
        transaction.streamGeneration=GENERATION;
        transaction.position=position(ordinal);
        var change=new Change();
        change.eventId=transaction.id+":0";
        change.tableId=table.id;
        change.operation=Change.Operation.INSERT;
        change.after=List.of(Cell.value(Integer.toString(ordinal)));
        transaction.changes.add(change);
        return transaction;
    }

    private static void refuses(String code,Action action)throws Exception{
        try{action.run();throw new AssertionError("Expected "+code);}
        catch(IllegalStateException rejected){require(code.equals(rejected.getMessage()),"Expected "+code+", got "+rejected.getMessage());}
        catch(SyncFailure rejected){require(code.equals(rejected.code),"Expected "+code+", got "+rejected.code);}
    }

    @FunctionalInterface private interface Action{void run()throws Exception;}
    private static void require(boolean condition,String detail){if(!condition)throw new AssertionError(detail);}
}
