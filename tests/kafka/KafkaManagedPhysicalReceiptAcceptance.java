package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.PipelineSinks;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.platform.ClusterConfig;
import io.github.rivomesh.platform.ConsoleServer;
import io.github.rivomesh.platform.PlatformConfig;
import io.github.rivomesh.platform.TaskBackend;
import io.github.rivomesh.platform.TaskService;
import io.github.rivomesh.platform.TaskWorker;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeTopicsOptions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.acl.AccessControlEntry;
import org.apache.kafka.common.acl.AclBinding;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.Resource;
import org.apache.kafka.common.resource.ResourcePattern;
import org.apache.kafka.common.resource.ResourceType;
import static io.github.rivomesh.cdc.KafkaPhysicalOwnershipAcceptance.*;
import static org.apache.kafka.common.acl.AclOperation.*;

/** Real managed roles and native Kafka readback. The fixture injects synthetic transactions after Worker admission. */
public final class KafkaManagedPhysicalReceiptAcceptance {
    private static final String TASK="managed-physical",SUBSCRIPTION="kafka",OWNER="receipt-agent";
    private static final String TOPIC="managed.receipt.business",GENERATION="native-managed-receipt";
    private static final String PEER="peer",PEER_TOPIC="managed.receipt.peer",CONTROL="managed.receipt.control";
    private static final String TASK_ROUTE="/api/tasks/"+TASK,RECEIPTS=TASK_ROUTE+"/recovery-receipts/";
    private static final String PHYSICAL=TASK_ROUTE+"/kafka-physical-receipt";
    private static final String REVIEW="managed_physical_predecessor";
    private static final String PLAN=TASK_ROUTE+"/kafka-notice-plan",APPROVALS=TASK_ROUTE+"/kafka-notice-approvals";
    private static final String APPROVAL_ID="managed_sender_approval";
    private static final String PREFLIGHT=APPROVALS+"/"+APPROVAL_ID+"/preflight";
    private static final TopicPartition PARTITION=new TopicPartition(TOPIC,0);
    private static final TopicPartition PEER_PARTITION=new TopicPartition(PEER_TOPIC,0),CONTROL_PARTITION=new TopicPartition(CONTROL,0);
    private static final TableSchema TABLE=schema();

    public static void main(String[] args)throws Exception{
        String secret=System.getenv("RIVOMESH_KAFKA_FIXTURE_SECRET");
        if(secret==null||!secret.matches("[a-f0-9]{48}"))throw new IllegalArgumentException("Fixture credentials are required");
        boolean firstSend=args.length==3&&"--ratis-first-send".equals(args[2]);
        boolean ratisDispatch=args.length==3&&"--ratis-notice-dispatch".equals(args[2]);
        boolean ratis=ratisDispatch||firstSend||args.length==3&&"--ratis-physical-receipt".equals(args[2]);
        boolean dispatch=ratisDispatch||args.length==3&&"--notice-dispatch".equals(args[2]);
        boolean notice=dispatch||args.length==3&&"--notice-preflight".equals(args[2]);
        Path home=Path.of(args[1]);
        if("--control-preflight".equals(args[0])){
            String endpoint="127.0.0.1:1";
            var business=target(endpoint,secret,TOPIC);
            String fixtureCluster=Codec.sha256("fixture cluster");
            var profile=notice?configureNotice(business,peerTarget(endpoint,secret),List.of(endpoint),secret,
                    fixtureCluster,Uuid.randomUuid()):null;
            if(firstSend||ratisDispatch) pinTopic(business,fixtureCluster,Uuid.randomUuid());
            if(ratisDispatch) pinTopic(profile.peer(),fixtureCluster,Uuid.randomUuid());
            runManagement(home,secret,business,null,profile,ratis);
            return;
        }
        List<String> bootstrap=List.of(args[0].split(","));
        require(bootstrap.size()==(notice?3:1),"Kafka fixture has incorrect broker count");
        var destination=target(bootstrap.getFirst(),secret,TOPIC);
        try(Admin broker=Admin.create(adminProperties(destination,secret))){
            await(()->broker.describeCluster().nodes().get(5,TimeUnit.SECONDS),nodes->nodes.size()==bootstrap.size());
            createTopic(broker);
            var acls=new ArrayList<>(List.of(acl(ResourceType.TOPIC,TOPIC,READ),acl(ResourceType.TOPIC,TOPIC,WRITE),
                    acl(ResourceType.TOPIC,TOPIC,DESCRIBE_CONFIGS),acl(ResourceType.CLUSTER,Resource.CLUSTER_NAME,DESCRIBE_CONFIGS),
                    acl(ResourceType.CLUSTER,Resource.CLUSTER_NAME,IDEMPOTENT_WRITE)));
            NoticeProfile profile=null;
            if(notice){
                var peer=peerTarget(bootstrap.getFirst(),secret);
                var configs=new LinkedHashMap<>(KAFKA_CONFIG);
                configs.put("max.message.bytes",Integer.toString(peer.messaging.maxMessageBytes+4096));
                broker.createTopics(List.of(new NewTopic(PEER_TOPIC,1,(short)1).configs(configs))).all().get(15,TimeUnit.SECONDS);
                createControl(broker);
                var control=await(()->describe(broker,CONTROL),d->d.partitions().getFirst().isr().size()==3);
                String cluster=broker.describeCluster().clusterId().get(10,TimeUnit.SECONDS);
                profile=configureNotice(destination,peer,bootstrap,secret,Codec.sha256("KAFKA:"+cluster),control.topicId());
                if(dispatch){
                    destination.messaging.retainPublicationAttempts=true;
                    acls.add(acl(ResourceType.CLUSTER,Resource.CLUSTER_NAME,DESCRIBE));
                    for(var target:List.of(destination,peer)){
                        var topic=describe(broker,target.messaging.topic);
                        target.messaging.physicalTopic=new PublicationOwnership.Topic(Codec.sha256("KAFKA:"+cluster),topic.topicId().toString());
                    }
                    acls.add(new AclBinding(new ResourcePattern(ResourceType.TRANSACTIONAL_ID,"rivomesh-kafka-notice-",PatternType.PREFIXED),
                            new AccessControlEntry("User:fixture-writer","*",WRITE,AclPermissionType.ALLOW)));
                }
                acls.addAll(List.of(acl(ResourceType.TOPIC,PEER_TOPIC,READ),acl(ResourceType.TOPIC,PEER_TOPIC,WRITE),
                        acl(ResourceType.TOPIC,PEER_TOPIC,DESCRIBE_CONFIGS),acl(ResourceType.TOPIC,CONTROL,READ),
                        acl(ResourceType.TOPIC,CONTROL,DESCRIBE_CONFIGS),writerAcl(CONTROL,WRITE),writerAcl(TOPIC,DESCRIBE)));
            }
            if(firstSend){
                String cluster=broker.describeCluster().clusterId().get(10,TimeUnit.SECONDS);
                pinTopic(destination,Codec.sha256("KAFKA:"+cluster),topicId(broker));
                acls.add(acl(ResourceType.CLUSTER,Resource.CLUSTER_NAME,DESCRIBE));
            }
            broker.createAcls(acls).all().get(15,TimeUnit.SECONDS);
            awaitBusinessAccess(destination);
            if(profile!=null)awaitBusinessAccess(profile.peer());
            runManagement(home,secret,destination,broker,profile,ratis);
        }
    }

    private static void pinTopic(PipelineConfig.Target target,String cluster,Uuid topic){
        target.messaging.physicalTopic=new PublicationOwnership.Topic(cluster,topic.toString());
    }

    private record NoticeProfile(PipelineConfig.Target peer,PlatformConfig.MessageNoticeWriter writer){}
    private static NoticeProfile configureNotice(PipelineConfig.Target business,PipelineConfig.Target peer,List<String> bootstrap,
                                                   String secret,String cluster,Uuid topic){
        var declared=new PipelineConfig.MessageNotice();declared.reservationId=java.util.UUID.randomUUID().toString();
        declared.controlTopic=CONTROL;declared.clusterSha256=cluster;declared.topicId=topic.toString();
        business.messaging.recoveryNotice=declared;
        var writer=new PlatformConfig.MessageNoticeWriter();writer.taskId=TASK;writer.targetId=SUBSCRIPTION;
        writer.bootstrapServers=bootstrap;writer.username="fixture-writer";writer.password=secret+"-writer";
        writer.clusterSha256=cluster;writer.topicId=topic.toString();
        return new NoticeProfile(peer,writer);
    }
    private static PipelineConfig.Target peerTarget(String endpoint,String secret){
        var peer=target(endpoint,secret,PEER_TOPIC);peer.id=PEER;peer.messaging.maxMessageBytes=128*1024;return peer;
    }

    private static void runManagement(Path home,String secret,PipelineConfig.Target destination,Admin broker,
                                      NoticeProfile notice,boolean ratis)throws Exception{
        String token=secret+"-controller",operator=secret+"-operator",store="jdbc:h2:mem:managed-"+secret+";DB_CLOSE_DELAY=-1";
        byte[] controlSecret=new byte[32];new SecureRandom().nextBytes(controlSecret);
        String key=Base64.getEncoder().encodeToString(controlSecret);
        Map<String,Integer> peers=null;
        if(ratis){
            try(var a=new java.net.ServerSocket(0);var b=new java.net.ServerSocket(0);var owner=new java.net.ServerSocket(0)){
                peers=Map.of("controller-a",a.getLocalPort(),"controller-b",b.getLocalPort(),OWNER,owner.getLocalPort());
            }
        }
        var a=management(home,"controller-a",ClusterConfig.Role.CONTROLLER,store,key,token,operator,peers);
        var b=management(home,"controller-b",ClusterConfig.Role.CONTROLLER,store,key,token,operator,peers);
        var owner=management(home,OWNER,ClusterConfig.Role.AGENT,store,key,token,operator,peers);
        owner.publicationOwnershipEvidence=true;
        if(ratis&&notice!=null){
            for(var member:List.of(a,b,owner)){
                member.cluster.ratis.fixedMessageRoutes=true;
                member.publicationOwnershipEvidence=true;
            }
        }
        if(notice!=null)owner.messageNoticeWriters=List.of(notice.writer());
        var worker=new SyntheticWorkerFactory();
        try(TaskService aService=new TaskService(a);TaskService bService=new TaskService(b);
            TaskService agentService=new TaskService(owner,new TaskBackend.Database(),worker);
            ConsoleServer one=new ConsoleServer(a,aService);ConsoleServer two=new ConsoleServer(b,bService);
            ConsoleServer agent=new ConsoleServer(owner,agentService)){
            one.start();two.start();agent.start();
            var first=new Management(one,token,ratis);var second=new Management(two,token,ratis);
            if(ratis){
                for(var endpoint:List.of(first,second,new Management(agent,token))){
                    await(()->endpoint.ready(),Boolean::booleanValue);
                }
            }else{
                require("CONTROLLER".equals(first.read("/api/session").path("nodeRole").asText())
                        &&"CONTROLLER".equals(second.read("/api/session").path("nodeRole").asText()),"Controllers must use separate execution");
                new Management(agent,token).exchange("GET","/api/tasks",null,null,404);
                first.createOperator(operator);
            }
            first.create(notice==null?List.of(destination):List.of(destination,notice.peer()),ratis);
            if(ratis&&notice!=null)first.rejectKafkaAlias(destination);
            first.action("START","start_physical_fixture");
            var launched=worker.worker.poll(12,TimeUnit.SECONDS);
            require(launched!=null&&OWNER.equals(launched.grant().member().member().node()),"Agent did not issue its real member grant");
            require(first.task().path(ratis?"configurationVersion":"activeConfigurationVersion").asText().equals(launched.grant().scope().configurationVersion()),
                    "Worker grant used a different active configuration");
            if(broker==null){
                if(notice!=null){
                    var missing=Codec.JSON.createObjectNode().put("expectedRevision",first.task().path("revision").asText())
                            .put("approvalScopeSha256","0".repeat(64));
                    require("RECOVERY_RECEIPT_NOT_FOUND".equals(first.exchange("POST",PREFLIGHT,null,missing,404).path("code").asText()),
                            "Exact application does not expose the durable approval preflight");
                }
                first.action("STOP","stop_control_preflight");
                System.out.println("PASS three management entries share authority and issue a bound Worker grant before broker startup.");
                return;
            }

            PipelineConfig workerConfig=PipelineConfig.load(launched.configuration());
            boolean fixed=destination.messaging.physicalTopic!=null;
            var settings=workerConfig.existingJournalSettings();settings.publicationOwnershipGrant=launched.grant();
            try(JdbcJournal journal=new JdbcJournal(settings)){
                var physical=seedFailure(journal,workerConfig,launched.grant());
                var topic=topicId(broker);
                require(physical.receipt().observation().topic().topicId().equals(topic.toString()),"Retained receipt does not identify the business Topic");
                first.action("PAUSE","pause_physical_fixture");
                var previous=first.review();
                if(fixed&&notice!=null){
                    require("REJECTED_BEFORE_SEND".equals(previous.path("kafkaReview").path("deliveryAttempt").asText()),
                            "Original Kafka failure does not carry durable pre-send evidence");
                    require(previous.equals(second.read(RECEIPTS+REVIEW)),"Controllers disagree on Kafka send evidence");
                    System.out.println("PASS both Controllers read the retained pre-send rejection for the exact Kafka transaction.");
                }
                String revision=first.task().path("revision").asText();
                var lookup=Codec.JSON.createObjectNode().put("expectedRevision",revision).put("predecessorRequestId",REVIEW);
                new Management(two,operator).exchange("POST",PHYSICAL,null,lookup,403);
                long before=offset(broker);
                JsonNode checked=first.lookup(lookup,200);
                require(checked.equals(second.lookup(lookup,200))&&checked.equals(first.lookup(lookup,200)),
                        "Replaying the read through either Controller changed its receipt");
                require("VERIFIED".equals(checked.path("status").asText())
                        &&Long.toString(physical.receipt().sequence()).equals(checked.path("acknowledgedSequence").asText())
                        &&launched.grant().scope().configurationVersion().equals(checked.path("configurationVersion").asText())
                        &&Codec.sha256(Codec.encode(physical)).equals(checked.path("receiptSha256").asText()),
                        "Controller did not verify the exact retained Agent receipt");
                require(!Instant.parse(checked.path("acknowledgedAt").asText()).isBefore(Instant.parse(checked.path("publishedAt").asText()))
                        &&!checked.has("signature")&&!checked.has("nativeReceipts")&&!checked.has("executionAuthorized")
                        &&!checked.toString().contains(secret),"Receipt response is not redacted and read-only");
                require(before==offset(broker)&&broker.listConsumerGroups().all().get(10,TimeUnit.SECONDS).isEmpty()
                        &&journal.subscriptions().getFirst().acknowledged==physical.receipt().sequence(),"Query advanced a Kafka or journal checkpoint");
                if(notice!=null){
                    if(fixed)verifyDispatch(first,second,new Management(two,operator),journal,broker,physical,revision,
                            workerConfig,launched.grant(),()->{
                                agent.close();agentService.close();
                                var replacementService=new TaskService(owner,new TaskBackend.Database(),worker);
                                var replacementAgent=new ConsoleServer(owner,replacementService);
                                replacementAgent.start();
                                return ()->{try(replacementService;replacementAgent){}};
                            });
                    else verifyNoticePreflight(first,second,new Management(two,operator),journal,broker,physical,previous,revision,secret);
                    return;
                }

                if(ratis&&fixed){
                    String generation=launched.grant().historyOrigin().generation();
                    require(launched.grant().historyOrigin().initialConfiguration().equals(launched.grant().scope().configurationVersion()),
                            "First-send enrollment does not bind the CREATE configuration");
                    first.action("STOP","ratis_first_send_stop");
                    agent.close();
                    agentService.close();
                    try(var replacementTasks=new TaskService(owner,new TaskBackend.Database(),worker);
                        var replacement=new ConsoleServer(owner,replacementTasks)){
                        replacement.start();
                        await(()->new Management(replacement,token).ready(),Boolean::booleanValue);
                        String resumeId="ratis_first_send_restart";
                        var resume=second.actionBody("RESUME").put("errorCount",((Number)journal.status().get("errorGeneration")).longValue());
                        second.exchange("POST",TASK_ROUTE+"/actions",resumeId,resume,202);
                        second.operation(resumeId);
                        var restored=worker.worker.poll(15,TimeUnit.SECONDS);
                        require(restored!=null&&launched.grant().historyOrigin().equals(restored.grant().historyOrigin()),
                                "Restart did not preserve first-send enrollment");
                        require(offset(broker)==before&&physical.equals(new JdbcPublicationStore(journal,SUBSCRIPTION,null)
                                .publicationReceipt(generation,restored.grant())),"Restart adapted the Kafka proof or wrote another event");
                        second.action("STOP","ratis_first_send_done");
                    }
                    System.out.println("PASS Ratis first-send retained its native topic, initial configuration, original journal generation and signed receipt after owner restart.");
                    return;
                }

                broker.deleteTopics(List.of(TOPIC)).all().get(15,TimeUnit.SECONDS);
                await(()->broker.listTopics().names().get(5,TimeUnit.SECONDS),topics->!topics.contains(TOPIC));
                createTopic(broker);
                awaitBusinessAccess(destination);
                Uuid replacement=await(()->topicId(broker),id->!topic.equals(id));
                require(!topic.equals(replacement)&&offset(broker)==0,"Replacement Topic was not independently recreated");
                var missing=second.lookup(lookup,200);
                require("MISSING".equals(missing.path("status").asText())
                        &&"KAFKA_PHYSICAL_RECEIPT_TOPIC_CHANGED".equals(missing.path("code").asText())
                        &&!missing.has("receiptSha256")&&missing.equals(first.lookup(lookup,200)),"Replacement Topic received old evidence");
                require(previous.equals(second.read(RECEIPTS+REVIEW))
                        &&physical.equals(new JdbcPublicationStore(journal,SUBSCRIPTION,null).publicationReceipt(GENERATION,launched.grant())),
                        "The lookup changed either retained receipt");

                journal.resumePipeline(1);
                require("KAFKA_PHYSICAL_RECEIPT_FAILURE_CHANGED".equals(second.lookup(lookup,409).path("code").asText()),
                        "A resumed journal used the old retained failure scope");
                first.action("STOP","physical_new_revision_stop");
                require(!revision.equals(first.task().path("revision").asText()),"The fixture did not change the task revision");
                require("REVISION_CHANGED".equals(first.lookup(lookup,409).path("code").asText()),"The old task revision was accepted");
                require(offset(broker)==0&&broker.listConsumerGroups().all().get(10,TimeUnit.SECONDS).isEmpty()
                        &&journal.subscriptions().getFirst().acknowledged==1,"Recovery query moved data after Topic replacement");
                System.out.println("PASS "+(ratis?"Ratis":"JDBC")+" entries verified the exact TLS/SCRAM receipt; replay, changed Topic, stale failure/revision and RBAC passed.");
            }
        }
    }

    private static KafkaPhysicalReceipt.Signed seedFailure(JdbcJournal journal,PipelineConfig config,
                                                           PublicationOwnership.Grant grant)throws Exception{
        boolean fixed=config.targets.getFirst().messaging.physicalTopic!=null;
        String generation=fixed?grant.historyOrigin().generation():GENERATION;
        int acknowledged=fixed?2:1;
        journal.initialize(config.fingerprint(),generation,config.subscribers());
        var lease=journal.claim("synthetic-source",120000);
        var store=new JdbcPublicationStore(journal,SUBSCRIPTION,lease);
        var target=config.targets.getFirst();
        var peer=config.targets.size()==2?config.targets.get(1):null;
        try(var sink=nativeSink(target,store,grant);
            var healthy=peer==null?null:nativeSink(peer,new JdbcPublicationStore(journal,PEER,lease),grant)){
            sink.activate(lease.epoch);
            journal.saveSchema(lease,TABLE);
            var snapshot=journal.beginSnapshot(lease,"source",TABLE,position(0));
            journal.finishSnapshot(lease,snapshot);
            publishSnapshot(sink,lease.epoch,snapshot);
            if(healthy!=null){
                healthy.activate(lease.epoch);
                publishSnapshot(healthy,lease.epoch,snapshot);
            }
            for(int sequence=1;sequence<=acknowledged+1;sequence++){
                var input=transaction(sequence,generation,sequence>acknowledged);
                journal.append(lease,input);
                var normalized=journal.normalize(lease,journal.read(SUBSCRIPTION,1).getFirst(),
                        Map.of(TABLE.id,TABLE),Map.of(TABLE.id,position(0)),(position,id)->false);
                if(sequence<=acknowledged){
                    sink.apply(lease.epoch,sequence,normalized);
                    journal.acknowledge(lease,SUBSCRIPTION,sequence);
                }else{
                    try{sink.apply(lease.epoch,sequence,normalized);throw new AssertionError("Expected oversize publication refusal");}
                    catch(IllegalStateException refused){require("MESSAGE_TOO_LARGE".equals(refused.getMessage()),"Wrong native publication refusal");}
                    var diagnostic=new SubscriberFailure();diagnostic.phase=SubscriberFailure.Phase.TARGET_APPLY;
                    diagnostic.sequence=sequence;diagnostic.transactionId=input.id;diagnostic.projectedHash=Codec.sha256(Codec.encode(normalized));
                    journal.pauseFailure(lease,SUBSCRIPTION,"MESSAGE_TOO_LARGE",diagnostic);
                }
                if(healthy!=null){
                    healthy.apply(lease.epoch,sequence,normalized);
                    journal.acknowledge(lease,PEER,sequence);
                }
            }
            var proof=KafkaPublicationWire.proof(store.publicationReceipt(generation,grant));
            require(proof!=null&&KafkaPublicationWire.grant(grant).verifies(proof)&&proof.receipt().sequence()==acknowledged,"The publication did not retain a signed exact receipt");
            return proof;
        }finally{journal.release(lease);}
    }

    private static MessageSink nativeSink(PipelineConfig.Target target,JdbcPublicationStore store,PublicationOwnership.Grant grant)throws Exception{
        return new MessageSink(target.id,target.mappings,store,()->new KafkaMessagePublisher(KafkaTargetProvider.profile(BrokerMessageBindings.targetSettings(target))),target.messaging.maxMessageBytes,grant);
    }

    private static void publishSnapshot(MessageSink sink,long epoch,Journal.SnapshotState snapshot)throws Exception{
        sink.prepare(epoch,TABLE);
        sink.beginSnapshot(epoch,TABLE,snapshot);
        sink.finishSnapshot(epoch,TABLE,snapshot);
    }

    private static void verifyNoticePreflight(Management first,Management second,Management operator,JdbcJournal journal,
                                              Admin broker,KafkaPhysicalReceipt.Signed physical,JsonNode predecessor,
                                              String revision,String secret)throws Exception{
        var original=describe(broker,CONTROL).topicId();
        var before=offsets(broker);
        require(before.get(CONTROL_PARTITION)==0L&&broker.listConsumerGroups().all().get(10,TimeUnit.SECONDS).isEmpty(),
                "Preflight fixture control Topic or consumer group already has progress");
        var planInput=Codec.JSON.createObjectNode().put("expectedRevision",revision).put("predecessorRequestId",REVIEW);
        var plan=first.exchange("POST",PLAN,null,planInput,200);
        require("KAFKA_NOTICE_PLAN_REVIEWED".equals(plan.path("status").asText())
                &&"VERIFIED_AT_REVIEW".equals(plan.path("writerEntitlement").path("status").asText())
                &&plan.path("writerEntitlement").path("evidenceSha256").asText().matches("[0-9a-f]{64}")
                &&"VERIFIED_AT_REVIEW".equals(plan.path("catalogCoverage").path("status").asText()),
                "Expected real distinct TLS/SCRAM writer entitlement and peer catalog coverage");
        String hash=plan.path("approvalScopeSha256").asText();
        var approval=first.exchange("POST",APPROVALS,APPROVAL_ID,planInput.deepCopy().put("approvalScopeSha256",hash),200);
        require("RECORDED_BLOCKED".equals(approval.path("status").asText())&&hash.equals(approval.path("approvalScopeSha256").asText())
                &&approval.equals(second.read(RECEIPTS+APPROVAL_ID))&&!approval.path("executionAuthorized").asBoolean(true),
                "Actual conditions did not produce an immutable blocked approval");
        var input=Codec.JSON.createObjectNode().put("expectedRevision",revision).put("approvalScopeSha256",hash);
        operator.exchange("POST",PREFLIGHT,null,input,403);
        var verified=first.exchange("POST",PREFLIGHT,null,input,200);
        require(verified.equals(second.exchange("POST",PREFLIGHT,null,input,200)),"Native sender recheck differed across Controllers");
        require("SENDER_BLOCKED".equals(verified.path("status").asText())&&!verified.path("executionAuthorized").asBoolean(true)
                &&approval.path("approvalScopeSha256").equals(verified.path("approvalScopeSha256"))
                &&approval.path("plan").path("failure").equals(verified.path("failure"))
                &&original.toString().equals(verified.path("controlTopicId").asText())
                &&"VERIFIED".equals(verified.path("precedingPhysicalReceipt").path("status").asText())
                &&Codec.sha256(Codec.encode(physical)).equals(verified.path("precedingPhysicalReceipt").path("receiptSha256").asText())
                &&List.of("KAFKA_NOTICE_HISTORICAL_OWNERSHIP_UNVERIFIED","KAFKA_NOTICE_TOPIC_ID_PRODUCE_REQUIRED")
                    .equals(Codec.JSON.convertValue(verified.path("blockers"),List.class))
                &&!verified.toString().contains(secret)&&!verified.toString().contains("fixture-writer"),
                "Sender prerequisite report lost its scope, redaction or historical blocker");
        assertNativeProgress(journal,broker,before);
        System.out.println("PASS RF3 TLS/SCRAM approval and both Controller preflight reads match exact original failure, topic and actor.");

        broker.deleteTopics(List.of(CONTROL)).all().get(15,TimeUnit.SECONDS);
        await(()->broker.listTopics().names().get(5,TimeUnit.SECONDS),topics->!topics.contains(CONTROL));
        createControl(broker);
        var replacement=await(()->describe(broker,CONTROL),d->!original.equals(d.topicId())&&d.partitions().getFirst().isr().size()==3);
        require(!original.equals(replacement.topicId()),"The control Topic replacement did not use a new UUID");
        for(Management entry:List.of(first,second))
            require("KAFKA_NOTICE_CONTROL_TOPIC_CHANGED".equals(entry.exchange("POST",PREFLIGHT,null,input,409).path("code").asText()),
                    "Preflight accepted an old control Topic UUID");
        assertNativeProgress(journal,broker,before);
        System.out.println("PASS both Controllers reject same-name replacement of the RF3 control Topic.");

        var oldVersion=first.task().path("activeConfigurationVersion").asText();
        second.changeConfiguration();
        var current=first.task();
        require(!oldVersion.equals(current.path("activeConfigurationVersion").asText())&&!revision.equals(current.path("revision").asText()),
                "The fixture did not activate a distinct task configuration");
        require("REVISION_CHANGED".equals(first.exchange("POST",PREFLIGHT,null,input,409).path("code").asText())
                &&"REVISION_CHANGED".equals(second.exchange("POST",PREFLIGHT,null,
                        input.deepCopy().put("expectedRevision",current.path("revision").asText()),409).path("code").asText()),
                "The original approval was accepted across a real configuration change");
        require(approval.equals(first.read(RECEIPTS+APPROVAL_ID))&&predecessor.equals(second.read(RECEIPTS+REVIEW)),
                "Refusing sender preflight changed a historical receipt");
        assertNativeProgress(journal,broker,before);
        System.out.println("PASS updated configuration is rejected; control and business offsets, groups and both journal ACKs are unchanged.");
    }

    private static void verifyDispatch(Management first,Management second,Management other,JdbcJournal journal,
                                       Admin broker,KafkaPhysicalReceipt.Signed physical,String revision,PipelineConfig config,
                                       PublicationOwnership.Grant grant,Read<AutoCloseable> restartAgent)throws Exception{
        require("3.9.2".equals(org.apache.kafka.common.utils.AppInfoParser.getVersion())
                &&"4.1.2".equals(io.github.rivomesh.kafka.notice.internal.common.utils.AppInfoParser.getVersion()),
                "Packed Kafka clients do not resolve separate build identities");
        var original=describe(broker,CONTROL).topicId();
        var baseline=offsets(broker);
        var before=journal.inspectFailure(SUBSCRIPTION,1,200_000);
        var planInput=Codec.JSON.createObjectNode().put("expectedRevision",revision).put("predecessorRequestId",REVIEW);
        var preview=first.exchange("POST",PLAN,null,planInput,200);
        require(preview.path("catalogCoverage").path("fixedHistorySha256").asText().matches("[0-9a-f]{64}")
                &&preview.path("writerEntitlement").path("physicalTransactionsReady").asBoolean(),
                "Missing independently signed route history or native transaction feature");
        var plan=preview.path("plan");
        String hash=preview.path("approvalScopeSha256").asText();
        var approval=first.exchange("POST",APPROVALS,APPROVAL_ID,planInput.deepCopy().put("approvalScopeSha256",hash),200);
        require("RECORDED".equals(approval.path("status").asText())&&approval.equals(second.read(RECEIPTS+APPROVAL_ID)),
                "Approval must be recorded on both Controllers");
        var input=Codec.JSON.createObjectNode().put("expectedRevision",revision).put("approvalScopeSha256",hash);
        var ready=first.exchange("POST",PREFLIGHT,null,input,200);
        require(ready.equals(second.exchange("POST",PREFLIGHT,null,input,200))&&"SENDER_READY".equals(ready.path("status").asText())
                &&ready.path("blockers").isEmpty()&&"VERIFIED".equals(ready.path("precedingPhysicalReceipt").path("status").asText())
                &&physical.receipt().sequence()==2&&baseline.equals(offsets(broker)),
                "Approval preflight must preserve all offsets and use the last exact business ACK");
        String dispatch=APPROVALS+"/"+APPROVAL_ID+"/dispatch",send="uuid_native_dispatch";
        other.exchange("POST",dispatch,send,input,403);
        first.exchange("POST",dispatch,send,input.deepCopy().put("approvalScopeSha256","0".repeat(64)),409);
        require(baseline.equals(offsets(broker)),"Rejected authorization caused a native write");
        System.out.println("PASS both Controllers verify broker capabilities, complete managed route history, and the exact latest ACK.");

        first.exchange("POST",dispatch,send,input,200);
        var receipt=awaitDispatch(second,send,"SUCCEEDED");
        require(receipt.equals(first.read(RECEIPTS+send))&&receipt.equals(second.exchange("POST",dispatch,send,input,200)),
                "Cross-entry dispatch replay changed the retained receipt");
        var nativeReceipt=receipt.path("nativeReceipt");
        require("KAFKA_NOTICE_NATIVE_RECEIPT_VERIFIED".equals(receipt.path("code").asText())
                &&plan.path("noticeId").equals(nativeReceipt.path("noticeId"))
                &&plan.path("payloadSha256").equals(nativeReceipt.path("payloadSha256"))
                &&original.toString().equals(nativeReceipt.path("topicId").asText())&&nativeReceipt.path("nativeOffset").asLong(-1)==0,
                "Native receipt has the wrong approved identity");
        var sent=offsets(broker);
        require(sent.get(CONTROL_PARTITION)==2L&&sent.get(PARTITION).equals(baseline.get(PARTITION))
                &&sent.get(PEER_PARTITION).equals(baseline.get(PEER_PARTITION)),
                "The committed notice and its marker must be the only writes");
        var post=journal.inspectFailure(SUBSCRIPTION,1,200_000);
        require(before.rawHash.equals(post.rawHash)&&before.normalizedHash.equals(post.normalizedHash)
                &&journal.subscriptions().stream().allMatch(row->row.acknowledged==(SUBSCRIPTION.equals(row.id)?2:3))
                &&broker.listConsumerGroups().all().get(10,TimeUnit.SECONDS).isEmpty(),
                "Notice changed a source transaction, journal ACK, or group");
        System.out.println("PASS one approved RF3 notice commits; both Controllers replay the same exact receipt without advancing either business destination.");

        var skipped=verifyTerminalSkip(first,second,other,journal,broker,physical,revision,config,grant,restartAgent,sent);
        broker.deleteTopics(List.of(CONTROL)).all().get(15,TimeUnit.SECONDS);
        await(()->broker.listTopics().names().get(5,TimeUnit.SECONDS),names->!names.contains(CONTROL));
        createControl(broker);
        await(()->describe(broker,CONTROL),topic->!original.equals(topic.topicId()));
        first.exchange("POST",dispatch,"uuid_native_replaced",input,409);
        require(offsets(broker).get(CONTROL_PARTITION)==0L&&receipt.equals(second.read(RECEIPTS+send)),
                "Replacement Topic had a write or changed the held receipt");
        var proof=skipped.terminalNotice;
        try{
            MessageTerminalSkip.verifyRetained(config,config.targets.getFirst(),proof);
            throw new AssertionError("An identically named replacement Kafka Topic satisfied the original skip receipt");
        }catch(IllegalStateException refused){
            require("KAFKA_NOTICE_CONTROL_TOPIC_CHANGED".equals(refused.getMessage()),"Wrong replacement Topic refusal");
        }
        System.out.println("PASS a same-name control Topic replacement refuses later dispatch and preserves the original native receipt.");
    }

    private static io.github.rivomesh.recovery.SkipReceipt verifyTerminalSkip(
            Management first,Management second,Management other,JdbcJournal journal,Admin broker,KafkaPhysicalReceipt.Signed physical,
            String revision,PipelineConfig config,PublicationOwnership.Grant grant,Read<AutoCloseable> restartAgent,
            Map<TopicPartition,Long> baseline)throws Exception{
        String approvalId="managed_terminal_approval",send="managed_terminal_dispatch";
        String reason="Approve the synthetic oversized transaction gap";
        var planInput=Codec.JSON.createObjectNode().put("expectedRevision",revision)
                .put("predecessorRequestId",REVIEW).put("skipReason",reason);
        other.exchange("POST",PLAN,null,planInput,403);
        var preview=first.exchange("POST",PLAN,null,planInput,200);
        var plan=preview.path("plan");
        require(reason.equals(plan.path("terminal").path("reason").asText()),"Skip approval did not retain the exact reason");
        String hash=preview.path("approvalScopeSha256").asText();
        var approvalInput=planInput.deepCopy().put("approvalScopeSha256",hash);
        first.exchange("POST",APPROVALS,"managed_bad_terminal_reason",
                approvalInput.deepCopy().put("skipReason","Different reason must be refused"),409);
        first.exchange("POST",APPROVALS,approvalId,approvalInput,200);
        String dispatch=APPROVALS+"/"+approvalId+"/dispatch";
        var input=Codec.JSON.createObjectNode().put("expectedRevision",revision).put("approvalScopeSha256",hash);
        require("SENDER_READY".equals(second.exchange("POST",APPROVALS+"/"+approvalId+"/preflight",null,input,200)
                .path("status").asText()),"Terminal plan was not authorized to dispatch");
        require(baseline.equals(offsets(broker)),"Terminal approval alone wrote to Kafka");

        String subscriptionTable=journal.table("subscription");
        try(var c=journal.connect();var sql=c.createStatement()){
            sql.execute("ALTER TABLE "+subscriptionTable+" ADD CONSTRAINT fixture_terminal_ack CHECK (subscription_id <> 'kafka' OR acknowledged <> 3)");
        }
        first.exchange("POST",dispatch,send,input,200);
        await(()->offsets(broker).get(CONTROL_PARTITION),offset->offset==baseline.get(CONTROL_PARTITION)+2);
        awaitDispatch(second,send,"UNKNOWN");
        require(journal.subscriptions().stream().allMatch(row->row.acknowledged==(SUBSCRIPTION.equals(row.id)?2:3)),
                "A native confirmation without the journal commit changed an ACK");
        String noticeId=plan.path("noticeId").asText();
        require("PREPARED".equals(TransactionSkipRecovery.lookup(journal,noticeId).state),
                "Expected a recoverable gap intent after the journal rollback");
        try{
            journal.resumePipeline(1);
            throw new AssertionError("An incomplete Kafka skip allowed ordinary resume");
        }catch(IllegalStateException pending){require("SKIP_RECOVERY_PENDING".equals(pending.getMessage()),"Wrong resume refusal");}

        try(var restarted=restartAgent.get()){
            try(var c=journal.connect();var sql=c.createStatement()){
                sql.execute("ALTER TABLE "+subscriptionTable+" DROP CONSTRAINT fixture_terminal_ack");
            }
            var receipt=awaitDispatch(second,send,"SUCCEEDED");
            require("KAFKA_NOTICE_TRANSACTION_SKIPPED".equals(receipt.path("code").asText())
                    &&"3".equals(receipt.path("nativeReceipt").path("skippedSequence").asText())
                    &&receipt.equals(first.read(RECEIPTS+send))&&receipt.equals(second.exchange("POST",dispatch,send,input,200)),
                    "Restart did not preserve the original terminal receipt across Controllers");
        }
        var stored=TransactionSkipRecovery.lookup(journal,noticeId);
        var skip=stored.receipt;
        var after=offsets(broker);
        var publication=new JdbcPublicationStore(journal,SUBSCRIPTION,null);
        require("COMPLETED".equals(stored.state)&&skip.terminalNotice.offset()==baseline.get(CONTROL_PARTITION)
                &&physical.equals(publication.publicationReceipt(stored.plan.generation,grant))
                &&publication.checkpoint().sequence==3&&noticeId.equals(publication.checkpoint().skipOperation)
                &&journal.subscriptions().stream().allMatch(row->row.acknowledged==3)
                &&after.get(CONTROL_PARTITION)==baseline.get(CONTROL_PARTITION)+2
                &&after.get(PARTITION).equals(baseline.get(PARTITION))&&after.get(PEER_PARTITION).equals(baseline.get(PEER_PARTITION)),
                "Terminal replay appended another notice or changed the previous business proof");
        System.out.println("PASS Kafka RF3 notice survived journal rollback and Agent restart; only the selected logical ACK advanced exactly once.");

        journal.resumePipeline(1);
        journal.resume(SUBSCRIPTION,2);
        var grantField=PipelineConfig.class.getDeclaredField("publicationOwnershipGrant");
        require(grantField.trySetAccessible(),"Fixture could not install the real Worker grant");
        grantField.set(config,grant);
        var lease=journal.claim("synthetic-source-restarted",120000);
        try(var sink=PipelineSinks.open(config,config.targets.getFirst(),stored.plan.generation,journal,lease,
                publication.checkpoint().sequence)){
            sink.activate(lease.epoch);
            sink.prepare(lease.epoch,TABLE);
            journal.append(lease,transaction(4,stored.plan.generation,false));
            var next=journal.normalize(lease,journal.read(SUBSCRIPTION,1).getFirst(),
                    Map.of(TABLE.id,TABLE),Map.of(TABLE.id,position(0)),(position,id)->false);
            sink.apply(lease.epoch,4,next);
            journal.acknowledge(lease,SUBSCRIPTION,4);
        }finally{journal.release(lease);}
        require(offsets(broker).get(PARTITION)>after.get(PARTITION)&&offsets(broker).get(PEER_PARTITION).equals(after.get(PEER_PARTITION))
                &&journal.subscriptions().stream().allMatch(row->row.acknowledged==(SUBSCRIPTION.equals(row.id)?4:3)),
                "Restarted publisher did not continue after the logical gap");
        System.out.println("PASS reopened Kafka publisher reverified the exact native gap and published the next complete transaction.");
        return skip;
    }

    private static void assertNativeProgress(JdbcJournal journal,Admin broker,Map<TopicPartition,Long> baseline)throws Exception{
        var acknowledgments=new LinkedHashMap<String,Long>();
        for(var sub:journal.subscriptions())acknowledgments.put(sub.id,sub.acknowledged);
        require(baseline.equals(offsets(broker))&&broker.listConsumerGroups().all().get(10,TimeUnit.SECONDS).isEmpty()
                &&acknowledgments.equals(Map.of(SUBSCRIPTION,1L,PEER,2L)),"A preflight read advanced a Kafka or journal position");
    }

    private static PlatformConfig management(Path base,String id,ClusterConfig.Role role,String store,String key,String token,
                                             String operator,Map<String,Integer> peers){
        var config=new PlatformConfig();config.port=0;config.pollMillis=100;config.authToken=token;
        config.tasksDirectory=base.resolve(id).resolve("tasks").toString();config.dataDirectory=base.resolve(id).resolve("data").toString();
        var cluster=new ClusterConfig();cluster.id="kafka-physical-query";cluster.nodeId=id;cluster.driver="org.h2.Driver";cluster.url=store;
        if(peers!=null){
            cluster.url=null;cluster.driver=null;
            cluster.ratis=new ClusterConfig.Ratis();
            cluster.ratis.peers=peers;cluster.ratis.commandKey=key;
            cluster.heartbeatMillis=250;cluster.leaseMillis=10000;
            var delegated=new PlatformConfig.User();
            delegated.id="fixture-reader";delegated.role=PlatformConfig.Role.OPERATOR;delegated.token=operator;
            delegated.taskIds=List.of(TASK);
            config.users=List.of(delegated);
            config.cluster=cluster;
            return config;
        }
        cluster.username="sa";cluster.password="";cluster.taskKey=key;cluster.sharedAccess=true;cluster.sharedTasks=true;
        cluster.recoveryReview=true;cluster.separateExecution=true;cluster.role=role;cluster.heartbeatMillis=250;cluster.leaseMillis=10000;
        config.cluster=cluster;return config;
    }

    private static final class SyntheticWorkerFactory implements TaskWorker.Factory {
        record Launch(Path configuration,PublicationOwnership.Grant grant){}
        final ArrayBlockingQueue<Launch> worker=new ArrayBlockingQueue<>(2);
        @Override public TaskWorker start(Path config,Path log,int heap){throw new AssertionError("Agent did not provide an ownership grant");}
        @Override public TaskWorker start(Path config,Path log,int heap,TaskWorker.LaunchOptions options)throws Exception{
            var grant=PublicationReceiptProtocol.require().decodeGrant(options.grant().encoded(),TASK,Files.readAllBytes(config));
            worker.add(new Launch(config,grant));
            return new TaskWorker(){
                private volatile boolean active=true;
                @Override public boolean alive(){return active;}
                @Override public int exitCode(){return 0;}
                @Override public void stop(){active=false;}
                @Override public void requestStop(){active=false;}
            };
        }
    }

    private static final class Management {
        private final HttpClient client=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
        private final String url,token;
        private final boolean ratis;
        Management(ConsoleServer console,String token){this(console,token,false);}
        Management(ConsoleServer console,String token,boolean ratis){
            url="http://127.0.0.1:"+console.port();this.token=token;this.ratis=ratis;
        }
        JsonNode exchange(String method,String route,String id,JsonNode body,int status)throws Exception{
            var builder=HttpRequest.newBuilder(URI.create(url+route)).timeout(Duration.ofSeconds(35)).header("Authorization","Bearer "+token);
            if(id!=null)builder.header("X-Request-ID",id);
            if(body!=null)builder.header("Content-Type","application/json");
            var reply=client.send(builder.method(method,body==null?HttpRequest.BodyPublishers.noBody():HttpRequest.BodyPublishers.ofString(body.toString()))
                    .build(),HttpResponse.BodyHandlers.ofString());
            var json=Codec.JSON.readTree(reply.body());
            require(reply.statusCode()==status,"Unexpected "+method+" "+route+" status "+reply.statusCode()+" code "+json.path("code").asText());
            return json;
        }
        JsonNode read(String route)throws Exception{return exchange("GET",route,null,null,200);}
        JsonNode task()throws Exception{return read(TASK_ROUTE);}
        boolean ready()throws Exception{
            var request=HttpRequest.newBuilder(URI.create(url+"/readyz")).timeout(Duration.ofSeconds(6)).build();
            return client.send(request,HttpResponse.BodyHandlers.discarding()).statusCode()==200;
        }
        void createOperator(String operator)throws Exception{
            var body=Codec.JSON.createObjectNode().put("id","fixture-reader").put("role","OPERATOR").put("enabled",true)
                    .put("token",operator).put("expectedRevision",read("/api/accounts").path("revision").asText());
            body.putArray("taskIds").add(TASK);body.putArray("nodeIds").add(OWNER);
            exchange("POST","/api/accounts","create_fixture_operator",body,201);
        }
        void rejectKafkaAlias(PipelineConfig.Target existing)throws Exception{
            String id="alias-reuses-physical-id", request="managed_physical_alias_create";
            var clone=Codec.JSON.convertValue(existing,PipelineConfig.Target.class);
            clone.url=clone.url.replace("127.0.0.1","localhost");
            clone.messaging.recoveryNotice=null;
            clone.messaging.retainPublicationAttempts=false;
            var config=new PipelineConfig();
            config.pipelineId=id;config.source.username="fixture-source";config.source.serverId++;
            config.databases=List.of("sales");config.targets.add(clone);config.publicationHistoryFromFirstSend=true;
            ObjectNode document=Codec.JSON.valueToTree(config);((ObjectNode)document.path("journal")).remove("path");
            ObjectNode body=Codec.JSON.createObjectNode().put("ownerNodeId","controller-b");body.set("config",document);
            exchange("POST","/api/tasks",request,body,202);
            var receipt=await(()->read("/api/tasks/"+id+"/control-commands/"+request),
                    row->Set.of("SUCCEEDED","REJECTED","FAILED","UNKNOWN").contains(row.path("phase").asText()));
            require("REJECTED".equals(receipt.path("phase").asText())
                    &&"DESTINATION_OVERLAP".equals(receipt.path("code").asText()),"A broker alias reused an assigned topic ID");
        }
        void create(List<PipelineConfig.Target> targets,boolean ratis)throws Exception{
            var config=new PipelineConfig();config.pipelineId=TASK;config.source.username="fixture-source";config.databases=List.of("sales");
            config.targets.addAll(targets);
            config.publicationHistoryFromFirstSend=targets.getFirst().messaging.physicalTopic!=null;
            ObjectNode document=Codec.JSON.valueToTree(config);((ObjectNode)document.path("journal")).remove("path");
            ObjectNode body=Codec.JSON.createObjectNode().put("ownerNodeId",OWNER);body.set("config",document);
            exchange("POST","/api/tasks","create_physical_fixture",body,202);
            operation("create_physical_fixture");
            require(OWNER.equals(task().path("ownerNodeId").asText())&&(ratis||!task().path("configurationPending").asBoolean(true)),"Owner configuration was not applied");
        }
        void changeConfiguration()throws Exception{
            String route=TASK_ROUTE+"/configuration",request="rotate_preflight_config";
            var saved=read(route);
            var config=((ObjectNode)saved.path("config")).deepCopy();
            ((ObjectNode)config.path("source")).put("password","synthetic-config-transition");
            var body=Codec.JSON.createObjectNode().put("expectedRevision",saved.path("revision").asText());
            body.set("config",config);
            exchange("PUT",route,request,body,202);
            operation(request);
            await(this::task,task->!task.path("configurationPending").asBoolean(true));
        }
        void action(String action,String id)throws Exception{
            exchange("POST",TASK_ROUTE+"/actions",id,actionBody(action),202);operation(id);
        }
        JsonNode review()throws Exception{
            var body=actionBody("REVIEW_KAFKA_RECEIPTS").put("subscriptionId",SUBSCRIPTION).put("errorCount",1);
            exchange("POST",TASK_ROUTE+"/actions",REVIEW,body,202);operation(REVIEW);
            JsonNode receipt=read(RECEIPTS+REVIEW);
            require(MessageReceiptReview.VERIFIED.equals(receipt.path("code").asText())&&OWNER.equals(receipt.path("ownerNodeId").asText()),
                    "Actual Agent native predecessor verification failed");
            return receipt;
        }
        private ObjectNode actionBody(String action)throws Exception{
            return Codec.JSON.createObjectNode().put("action",action).put("expectedRevision",task().path("revision").asText());
        }
        JsonNode lookup(JsonNode body,int status)throws Exception{return exchange("POST",PHYSICAL,null,body,status);}
        private void operation(String id)throws Exception{
            if(ratis){
                var operation=await(()->read(TASK_ROUTE+"/control-commands/"+id),
                        item->Set.of("SUCCEEDED","FAILED","REJECTED","UNKNOWN").contains(item.path("phase").asText()));
                require("SUCCEEDED".equals(operation.path("phase").asText()),
                        "Fixture operation failed "+id+" code "+operation.path("code").asText());
                return;
            }
            JsonNode operation=await(()->{
                for(JsonNode item:task().path("operations"))if(id.equals(item.path("id").asText()))return item;
                return Codec.JSON.createObjectNode();
            },item->Set.of("SUCCEEDED","FAILED","REJECTED").contains(item.path("status").asText()));
            require("SUCCEEDED".equals(operation.path("status").asText()),"Fixture operation failed "+id+" code "+operation.path("code").asText());
        }
    }

    private static void createTopic(Admin broker)throws Exception{
        broker.createTopics(List.of(new NewTopic(TOPIC,1,(short)1).configs(KAFKA_CONFIG))).all().get(15,TimeUnit.SECONDS);
    }
    private static void createControl(Admin broker)throws Exception{
        var policy=new LinkedHashMap<>(KAFKA_CONFIG);
        policy.put("max.message.bytes","65536");policy.put("min.insync.replicas","2");
        broker.createTopics(List.of(new NewTopic(CONTROL,1,(short)3).configs(policy))).all().get(15,TimeUnit.SECONDS);
    }
    private static org.apache.kafka.clients.admin.TopicDescription describe(Admin broker,String name)throws Exception{
        return broker.describeTopics(List.of(name)).allTopicNames().get(5,TimeUnit.SECONDS).get(name);
    }
    private static AclBinding writerAcl(String topic,AclOperation action){
        return new AclBinding(new ResourcePattern(ResourceType.TOPIC,topic,PatternType.LITERAL),
                new AccessControlEntry("User:fixture-writer","*",action,AclPermissionType.ALLOW));
    }
    private static Uuid topicId(Admin broker)throws Exception{
        return describe(broker,TOPIC).topicId();
    }
    private static long offset(Admin broker)throws Exception{
        return broker.listOffsets(Map.of(PARTITION,OffsetSpec.latest())).all().get(10,TimeUnit.SECONDS).get(PARTITION).offset();
    }
    private static Map<TopicPartition,Long> offsets(Admin broker)throws Exception{
        var nativeResult=broker.listOffsets(Map.of(PARTITION,OffsetSpec.latest(),PEER_PARTITION,OffsetSpec.latest(),
                CONTROL_PARTITION,OffsetSpec.latest())).all().get(10,TimeUnit.SECONDS);
        var offsets=new LinkedHashMap<TopicPartition,Long>();
        nativeResult.forEach((partition,result)->offsets.put(partition,result.offset()));
        return offsets;
    }
    private static void awaitBusinessAccess(PipelineConfig.Target target)throws Exception{
        try(Admin business=Admin.create(KafkaMessagePublisher.connectionProperties(KafkaTargetProvider.profile(BrokerMessageBindings.targetSettings(target))))){
            String topic=target.messaging.topic;
            await(()->{
                try{return business.describeTopics(List.of(topic),new DescribeTopicsOptions().includeAuthorizedOperations(true))
                        .allTopicNames().get(5,TimeUnit.SECONDS).get(topic).authorizedOperations();}
                catch(java.util.concurrent.ExecutionException waiting){
                    if(waiting.getCause() instanceof org.apache.kafka.common.errors.TopicAuthorizationException)return Set.<AclOperation>of();
                    throw waiting;
                }
            },allowed->allowed!=null&&allowed.containsAll(Set.of(READ,WRITE)));
        }
    }
    private static TableSchema schema(){
        var table=new TableSchema();table.id=TableSchema.identity("sales","","orders");table.database="sales";table.name="orders";
        var column=new TableSchema.Column();column.name="id";column.type=TableSchema.Type.STRING;table.columns.add(column);
        var payload=new TableSchema.Column();payload.name="payload";payload.type=TableSchema.Type.STRING;table.columns.add(payload);
        table.primaryKey.add("id");return table;
    }
    private static SourceTransaction transaction(int sequence,String generation,boolean oversized){
        var tx=new SourceTransaction();tx.id="fixture-tx-"+sequence;tx.streamGeneration=generation;tx.position=position(sequence);
        var row=new Change();row.eventId=tx.id+"-insert";row.tableId=TABLE.id;row.operation=Change.Operation.INSERT;
        row.after=List.of(Cell.value(Integer.toString(sequence)),Cell.value(oversized?"x".repeat(66536):"retained-fixture"));
        tx.changes.add(row);return tx;
    }
    private static SourcePosition position(int sequence){
        String uuid="25b043c4-e42d-41ad-960f-53a7f0958a73";
        String gtid=sequence<=1?uuid+":1":uuid+":1-"+sequence;
        return new SourcePosition(1,"MYSQL","fixture-source",Map.of("gtidSet",gtid,"serverUuid",uuid,
                "file","binlog.000001","offset",Integer.toString(104+sequence)));
    }
    @FunctionalInterface interface Read<T>{T get()throws Exception;}
    private static JsonNode awaitDispatch(Management controller,String request,String expected)throws Exception{
        long until=System.nanoTime()+TimeUnit.SECONDS.toNanos(50);
        JsonNode last;
        do{
            last=controller.read(RECEIPTS+request);
            if(expected.equals(last.path("status").asText()))return last;
            Thread.sleep(100);
        }while(System.nanoTime()<until);
        throw new AssertionError("Expected Kafka dispatch "+expected+", observed "+last.path("status").asText()
                +" ("+last.path("code").asText()+")");
    }
    private static <T>T await(Read<T> read,Predicate<T> condition)throws Exception{
        long until=System.nanoTime()+TimeUnit.SECONDS.toNanos(18);
        while(System.nanoTime()<until){
            try{
                T value=read.get();if(condition.test(value))return value;
            }catch(java.util.concurrent.ExecutionException retry){
                if(!(retry.getCause() instanceof org.apache.kafka.common.errors.UnknownTopicOrPartitionException))throw retry;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("Fixture did not reach the expected state");
    }
    private static void require(boolean valid,String message){if(!valid)throw new AssertionError(message);}
}
