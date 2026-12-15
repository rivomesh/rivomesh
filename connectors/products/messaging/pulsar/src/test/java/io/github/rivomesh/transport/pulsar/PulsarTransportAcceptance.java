package io.github.rivomesh.transport.pulsar;

import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.ConnectorProvider;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.ConfirmedPublisher;
import io.github.rivomesh.cdc.PulsarTargetProvider;
import org.apache.pulsar.client.admin.*;
import org.apache.pulsar.client.api.*;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.TimeUnit;

/** Executed against the actual shaded artifacts and a real broker, never included in the release. */
public final class PulsarTransportAcceptance {
    interface Checked {void run()throws Exception;}
    static void require(boolean condition,String message){if(!condition)throw new AssertionError(message);}
    static void retry(Checked call)throws Exception{
        long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(90);Exception last=null;
        while(System.nanoTime()<deadline){try{call.run();return;}catch(PulsarTransport.Failure failure){if(!failure.retryable)throw failure;last=failure;}catch(PulsarAdminException failure){if(failure.getStatusCode()<500)throw failure;last=failure;}Thread.sleep(250);}throw new AssertionError("Pulsar operation did not recover",last);
    }
    static PulsarTransport.Publication publication(String id){PulsarTransport.Publication p=new PulsarTransport.Publication();p.id=id;p.channel="sales.items";p.key="key-"+id;p.body=("{\"id\":\""+id+"\"}").getBytes(StandardCharsets.UTF_8);return p;}
    private static PulsarClient client(PulsarTransport.Settings settings)throws Exception{
        ClientBuilder builder=PulsarClient.builder().serviceUrl(settings.serviceUrl).operationTimeout(10,TimeUnit.SECONDS)
                .enableTlsHostnameVerification(true).allowTlsInsecureConnection(false);
        if(settings.token!=null)builder.authentication(AuthenticationFactory.token(settings.token));
        if(settings.tlsTrustCertsFilePath!=null)builder.tlsTrustCertsFilePath(io.github.rivomesh.api.BrokerCa.resolve(settings.tlsTrustCertsFilePath));
        return builder.build();
    }
    static List<String> read(PulsarTransport.Settings settings)throws Exception{
        List<String> result=new ArrayList<>();try(PulsarClient client=client(settings);Reader<byte[]> reader=client.newReader(Schema.BYTES).topic(settings.topic).startMessageId(MessageId.earliest).create()){
            for(int count=0;count<20;count++){Message<byte[]> message=reader.readNext(2,TimeUnit.SECONDS);if(message==null)break;require("sales.items".equals(message.getProperty("rivomesh_channel")),"Logical channel missing");require(("key-"+message.getProperty("rivomesh_event_id")).equals(message.getKey()),"Publication key changed");require(new String(message.getValue(),StandardCharsets.UTF_8).equals("{\"id\":\""+message.getProperty("rivomesh_event_id")+"\"}"),"Immutable body changed");result.add(message.getProperty("rivomesh_event_id"));}
        }return result;
    }
    private static void rejected(PulsarTransport.Settings settings,String code)throws Exception{
        try{PulsarTransport.check(settings);throw new AssertionError("Invalid secure connection was accepted");}
        catch(PulsarTransport.Failure refused){require(!refused.retryable&&code.equals(refused.code),"Expected "+code+" but received "+refused.code);}
    }
    private static void tls()throws Exception{
        PulsarTransport.Settings settings=new PulsarTransport.Settings();
        settings.serviceUrl="pulsar+ssl://pulsar:6651";
        settings.adminUrl="https://pulsar:8443";
        settings.cluster="standalone";
        settings.topic="persistent://public/default/rivomesh_tls_"+UUID.randomUUID().toString().replace("-","");
        settings.connectTimeoutMillis=2500;
        settings.requestTimeoutMillis=6000;
        String ref = "rivomesh://files/11111111-1111-4111-8111-111111111111@";
        io.github.rivomesh.api.BrokerCa.install(java.util.Map.of(ref + "1", "/fixture/ca.pem", ref + "2", "/fixture/untrusted.pem"));
        settings.tlsTrustCertsFilePath = ref + "1";
        settings.token=new String(Files.readAllBytes(Paths.get("/fixture/token")),StandardCharsets.US_ASCII).trim();
        String validToken=settings.token;
        settings.token=null;
        rejected(settings,"BROKER_AUTHENTICATION_REJECTED");
        settings.token=validToken;
        settings.tlsTrustCertsFilePath = ref + "2";
        rejected(settings,"BROKER_TLS_REJECTED");
        settings.tlsTrustCertsFilePath = ref + "1";
        settings.adminUrl="https://pulsar-other:8443";
        rejected(settings,"BROKER_TLS_REJECTED");
        settings.adminUrl="https://pulsar:8443";
        PulsarTransport.check(settings);
        System.out.println("PASS Pulsar TLS rejects absent authentication, untrusted CA and a mismatched hostname");
        String binding="tls-publication";
        try(PulsarTransport transport=new PulsarTransport(settings,binding)){
            retry(()->transport.prepare(true));
            transport.publish(Collections.singletonList(publication("first")));
            require(read(settings).equals(Collections.singletonList("first")),"TLS publication differs");
        }
        System.out.println("PASS Native TLS and JWT persist and read the exact Pulsar message");
        Path marker=Paths.get(System.getenv("RIVOMESH_PULSAR_RESTART_DIR"));
        Files.write(marker.resolve("restart.request"),new byte[]{1});
        long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(120);
        while(!Files.exists(marker.resolve("restart.done"))&&System.nanoTime()<deadline)Thread.sleep(100);
        require(Files.exists(marker.resolve("restart.done")),"TLS broker restart not executed");
        try(PulsarTransport transport=new PulsarTransport(settings,binding)){
            retry(()->transport.prepare(false));
            transport.publish(Collections.singletonList(publication("second")));
            require(read(settings).equals(Arrays.asList("first","second")),"TLS restart changed durable history");
        }
        System.out.println("PASS Trusted TLS reconnect keeps the existing topic identity and exact confirmed history");
    }
    private static PulsarTransport.Settings quorumSettings(String broker,String topic,boolean secure)throws Exception{
        PulsarTransport.Settings settings=new PulsarTransport.Settings();
        settings.serviceUrl=(secure?"pulsar+ssl://":"pulsar://")+broker+(secure?":6651":":6650");
        settings.adminUrl=(secure?"https://":"http://")+broker+(secure?":8443":":8080");
        if(secure){
            settings.tlsTrustCertsFilePath="/tls/ca.pem";
            settings.token=new String(Files.readAllBytes(Paths.get("/tls/token")),StandardCharsets.US_ASCII).trim();
        }
        settings.cluster="local-quorum";
        settings.topic=topic;
        settings.replicas=2;
        settings.connectTimeoutMillis=2500;
        settings.requestTimeoutMillis=8000;
        return settings;
    }
    private static void stage(Path markers,String name)throws Exception{
        Files.createFile(markers.resolve(name+".request"));
        long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(130);
        while(!Files.exists(markers.resolve(name+".ready"))&&System.nanoTime()<deadline)Thread.sleep(100);
        require(Files.exists(markers.resolve(name+".ready")),"Fault coordination timed out: "+name);
    }
    private static String replicatedPartitions(String broker, boolean secure, String saved, String id) throws Exception {
        var profile = quorumSettings(broker, "persistent://public/default/rivomesh-quorum-partitions", secure);
        profile.partitions = 2;
        try (var publisher = new PulsarTransport(profile, "partition-quorum")) {
            publisher.resumeProgress(saved);
            retry(() -> publisher.prepare(saved == null));
            if (saved != null) require(saved.equals(publisher.confirmedProgress()), "Partition cut changed on recovery");
            var left = publication(id + "-left");
            var right = publication(id + "-right");
            right.partition = 1;
            publisher.publish(List.of(left, right));
            String next = publisher.confirmedProgress();
            require(next != null && !next.equals(saved), "Partition receipt did not advance");
            return next;
        }
    }

    private static void quorum(boolean secure)throws Exception{
        Path markers=Paths.get(System.getenv("RIVOMESH_PULSAR_RESTART_DIR"));
        String topic="persistent://public/default/rivomesh-quorum";
        String binding="bookkeeper-quorum-acceptance";
        PulsarTransport.Settings primary=quorumSettings("broker-a",topic,secure);
        try(PulsarTransport transport=new PulsarTransport(primary,binding)){
            retry(()->transport.prepare(true));
            transport.publish(Collections.singletonList(publication("first")));
        }
        require(read(primary).equals(Collections.singletonList("first")),"Initial confirmation missing");
        readSubscription(primary,List.of("first"),true);
        System.out.println("PASS An active broker confirms a message with the configured two-BookKeeper quorum");
        String lanes = replicatedPartitions("broker-a", secure, null, "initial");
        stage(markers,"second-broker");
        PulsarTransport.Settings stable=quorumSettings("broker-b",topic,secure);
        PulsarAdminBuilder builder=PulsarAdmin.builder().serviceHttpUrl(stable.adminUrl).enableTlsHostnameVerification(true);
        if(secure){
            builder.tlsTrustCertsFilePath(stable.tlsTrustCertsFilePath).authentication(AuthenticationFactory.token(stable.token));
            PulsarTransport.Settings invalid=quorumSettings("broker-b",topic,true);
            invalid.token=null;
            rejected(invalid,"BROKER_AUTHENTICATION_REJECTED");
            rejected(quorumSettings("broker-wrong",topic,true),"BROKER_TLS_REJECTED");
            PulsarTransport.check(stable);
            System.out.println("PASS Both discovered brokers are verified with private TLS and Token; missing authentication and wrong SAN are rejected");
        }
        try(PulsarAdmin admin=builder.build()){
            require(admin.brokers().getActiveBrokers(stable.cluster).size()==2,"Expected two live brokers");
            require(primary.serviceUrl.equals(admin.lookups().lookupTopic(topic)),"Initial topic owner differs");
            Map<String,String> identity=admin.topics().getProperties(topic);
            require(binding.equals(identity.get(PulsarTransport.OWNER))&&"READY_V1".equals(identity.get(PulsarTransport.PROVISION)),
                    "Topic ownership or provisioning proof missing");
            org.apache.pulsar.common.policies.data.PersistencePolicies persistence=admin.topicPolicies().getPersistence(topic,true);
            require(persistence.getBookkeeperEnsemble()==2&&persistence.getBookkeeperWriteQuorum()==2
                    &&persistence.getBookkeeperAckQuorum()==2,"The topic does not require two bookies");
            boolean confirmedAfterBrokerFailure=false;
            try(PulsarTransport original=new PulsarTransport(stable,binding)){
                retry(()->original.prepare(false));
                stage(markers,"kill-owner");
                long transferDeadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(30);
                String owner=null;
                while(System.nanoTime()<transferDeadline){
                    try{owner=admin.lookups().lookupTopic(topic);}
                    catch(PulsarAdminException transientLookup){
                        if(transientLookup.getStatusCode()<500)throw transientLookup;
                    }
                    if(stable.serviceUrl.equals(owner))break;
                    Thread.sleep(250);
                }
                require(stable.serviceUrl.equals(owner),"New topic owner differs");
                try{
                    original.publish(Collections.singletonList(publication("after-broker")));
                    confirmedAfterBrokerFailure=true;
                }catch(PulsarTransport.Failure staleProducer){
                    require(staleProducer.retryable,"Owner loss did not report a retryable failure: "+staleProducer.code);
                }
            }
            List<String> confirmedHistory;
            try(PulsarTransport transport=new PulsarTransport(stable,binding)){
                retry(()->transport.prepare(false));
                if(!confirmedAfterBrokerFailure)transport.publish(Collections.singletonList(publication("after-broker")));
                confirmedHistory=read(stable);
                require(confirmedHistory.size()>=2&&"first".equals(confirmedHistory.get(0))
                        &&confirmedHistory.subList(1,confirmedHistory.size()).stream().allMatch("after-broker"::equals),
                        "Broker handoff changed confirmed history or the pending stable identity");
                require(identity.equals(admin.topics().getProperties(topic)),"Topic binding changed after broker handoff");
                System.out.println("PASS After the owning broker is killed the retry path confirms at the original topic binding through the survivor");
                readSubscription(stable,List.of("after-broker"),false);
                lanes = replicatedPartitions("broker-b", secure, lanes, "promoted");
                stage(markers,"lose-quorum");
                try{
                    transport.publish(Collections.singletonList(publication("quorum-retry")));
                    throw new AssertionError("Publication confirmed below the BookKeeper quorum");
                }catch(PulsarTransport.Failure failure){
                    require(failure.retryable,"BookKeeper disruption was not classified as retryable: "+failure.code);
                }
                System.out.println("PASS One surviving bookie cannot confirm a publication requiring two acknowledgements");
            }
            stage(markers,"restore-quorum");
            replicatedPartitions("broker-b", secure, lanes, "recovered");
            System.out.println("PASS Two physical partitions retained their receipts through broker promotion and bookie restart");
            String recoveredReceipt;
            try(PulsarTransport reopened=new PulsarTransport(stable,binding)){
                retry(()->reopened.prepare(false));
                reopened.publish(Collections.singletonList(publication("quorum-retry")));
                // The broker confirmed the first attempt, but the caller retries the same event.
                reopened.publish(Collections.singletonList(publication("quorum-retry")));
                recoveredReceipt=reopened.confirmedProgress();
            }
            List<String> history=read(stable);
            require(history.size()>confirmedHistory.size()
                    &&history.subList(0,confirmedHistory.size()).equals(confirmedHistory)
                    &&history.subList(confirmedHistory.size(),history.size()).stream().allMatch("quorum-retry"::equals),
                    "Recovery changed a confirmed message or the retried event identity");
            require(identity.equals(admin.topics().getProperties(topic)),"Recovery recreated or changed the topic binding");
            System.out.println("PASS Restarted bookies recover exact confirmed history and the pending stable event identity");
            if(secure){
                stage(markers,"lose-metadata-leader");
                PulsarTransport.Settings afterElection=quorumSettings("broker-b",topic+"-election",true);
                try(PulsarTransport transport=new PulsarTransport(afterElection,binding+"-election")){
                    retry(()->transport.prepare(true));
                    transport.publish(Collections.singletonList(publication("after-metadata-election")));
                }
                require(read(afterElection).equals(Collections.singletonList("after-metadata-election")),
                        "A newly bound topic did not confirm after metadata leader election");
                List<String> observed=read(stable);
                require(observed.equals(history),"Metadata leader loss changed history: expected "+history+", observed "+observed);
                require(identity.equals(admin.topics().getProperties(topic)),"Metadata leader loss changed the original topic binding");
                System.out.println("PASS Surviving ZooKeeper quorum elects a new leader and preserves the original topic while committing new metadata");
            }
            List<String> backlog=history.subList(1,history.size());
            Set<String> settled=readSubscription(stable,backlog,true);
            require(settled.equals(Set.of("after-broker","quorum-retry"))&&backlog.size()>settled.size(),
                    "Recovered backlog does not deduplicate repeated delivery to the two pending events");
            readSubscription(stable,List.of(),true);
            System.out.println("PASS The durable subscription resumes after the original ACK, replays unacknowledged backlog and keeps the new ACKs");
            verifyTopicLoss(stable,binding,admin,identity,recoveredReceipt);
        }
    }

    private static Set<String> readSubscription(PulsarTransport.Settings settings,List<String> expected,
                                                boolean acknowledge)throws Exception{
        Set<String> settled=new HashSet<>();
        try(PulsarClient client=client(settings);
            Consumer<byte[]> consumer=client.newConsumer(Schema.BYTES).topic(settings.topic)
                    .subscriptionName("native-quorum-acceptance").subscriptionType(SubscriptionType.Exclusive)
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).subscribe()){
            for(String id:expected){
                Message<byte[]> message=consumer.receive(8,TimeUnit.SECONDS);
                require(message!=null&&id.equals(message.getProperty("rivomesh_event_id"))
                                &&Arrays.equals(publication(id).body,message.getData()),
                        "Durable subscription did not return the expected original event "+id);
                if(acknowledge){
                    settled.add(id);
                    consumer.acknowledge(message);
                }
            }
            if(acknowledge)require(consumer.receive(1,TimeUnit.SECONDS)==null,"Unexpected pending delivery");
        }
        return settled;
    }

    private static void verifyTopicLoss(PulsarTransport.Settings settings, String binding, PulsarAdmin admin,
                                        Map<String,String> originalProperties,String recoveredReceipt)throws Exception {
        PulsarTransport.Publication terminal=publication("topic-loss-boundary");
        terminal.headers.put("rivomesh_kind","COMMIT");
        String receipt;
        try(PulsarTransport transport=new PulsarTransport(settings,binding)){
            transport.resumeProgress(recoveredReceipt);
            retry(()->transport.prepare(false));
            transport.publish(List.of(terminal));
            receipt=transport.confirmedProgress();
            require(transport.identity().equals(transport.verifyRetained(receipt,terminal.id,"COMMIT")),
                    "Original Pulsar history must prove the confirmation before fault injection");
            admin.topics().delete(settings.topic,true);
            expectFailure("PULSAR_RECOVERY_PUBLICATION_UNCERTAIN",
                    ()->transport.publish(List.of(publication("after-topic-loss"))));
            require(receipt.equals(transport.confirmedProgress()),"Active publisher advanced after topic loss");
        }

        try(PulsarTransport recovered=new PulsarTransport(settings,binding)){
            recovered.resumeProgress(receipt);
            expectFailure("MESSAGE_DESTINATION_MISSING_REBUILD_REQUIRED",()->recovered.prepare(true));
            require(receipt.equals(recovered.confirmedProgress()),"Missing topic changed the saved receipt");
        }
        require(!admin.topics().getList("public/default").contains(settings.topic),"Initialized topic was recreated");

        try(PulsarTransport operatorReplacement=new PulsarTransport(settings,binding)){
            retry(()->operatorReplacement.prepare(true));
        }
        require(originalProperties.equals(admin.topics().getProperties(settings.topic)),
                "Replacement must carry the same application binding and readiness");
        try(PulsarTransport recovered=new PulsarTransport(settings,binding)){
            recovered.resumeProgress(receipt);
            expectFailure("PULSAR_RECOVERY_PUBLICATION_UNCERTAIN",()->recovered.prepare(false));
            expectFailure("PULSAR_RECOVERY_PUBLICATION_UNCERTAIN",()->recovered.verifyRetained(receipt,terminal.id,"COMMIT"));
            require(receipt.equals(recovered.confirmedProgress()),"Empty replacement changed the saved receipt");
        }
        require(read(settings).isEmpty(),"Recovery sent to a replacement topic without the old receipt");
        System.out.println("PASS Initialized topic deletion is refused and a same-binding replacement cannot prove the original native receipt");
    }

    private static void expectFailure(String code, Checked action)throws Exception{
        try{
            action.run();
            throw new AssertionError("Expected Pulsar refusal "+code);
        }catch(PulsarTransport.Failure refused){
            require(!refused.retryable&&code.equals(refused.code),"Expected "+code+" but received "+refused.code);
        }
    }

    private static void sharedGroups(String service, String admin) throws Exception {
        var settings = new PulsarTransport.Settings();
        settings.serviceUrl = service;
        settings.adminUrl = admin;
        settings.cluster = "standalone";
        settings.topic = "persistent://public/default/rivomesh-shared-groups";
        String binding = "pulsar-shared-groups";
        var events = List.of(publication("one"), publication("two"), publication("three"), publication("four"));
        var expected = Set.of("one", "two", "three", "four");
        String progress;
        try (var publisher = new PulsarTransport(settings, binding); var client = PulsarTransport.client(settings)) {
            retry(() -> publisher.prepare(true));
            try (var workerA = subscribe(client, settings.topic, "business-a");
                 var workerB = subscribe(client, settings.topic, "business-a");
                 var independent = subscribe(client, settings.topic, "business-b")) {
                publisher.publish(events);
                var shared = new HashSet<String>();
                boolean aReceived = false;
                boolean bReceived = false;
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                while (shared.size() < expected.size() && System.nanoTime() < deadline) {
                    aReceived |= consume(workerA, shared, 250);
                    bReceived |= consume(workerB, shared, 250);
                }
                require(aReceived && bReceived && shared.equals(expected), "Shared workers did not divide deliveries");
                var separate = new HashSet<String>();
                for (int index = 0; index < events.size(); index++)
                    require(consume(independent, separate, 2500), "Independent subscription missed an event");
                require(separate.equals(expected), "Independent subscription did not receive a complete copy");
                progress = publisher.confirmedProgress();
            }
        }
        try (var restarted = new PulsarTransport(settings, binding)) {
            restarted.resumeProgress(progress);
            restarted.prepare(false);
            restarted.publish(List.of(publication("after-business-ack")));
            require(!progress.equals(restarted.confirmedProgress()), "Business ACK prevented receipt recovery");
        }
        System.out.println("PASS MC-01 Pulsar nonpartitioned Shared workers, independent subscriptions and receipt recovery after ACK");
    }

    private static Consumer<byte[]> subscribe(PulsarClient client, String topic, String name) throws Exception {
        return client.newConsumer(Schema.BYTES).topic(topic).subscriptionName(name)
                .subscriptionType(SubscriptionType.Shared).subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .receiverQueueSize(1).subscribe();
    }

    private static boolean consume(Consumer<byte[]> worker, Set<String> records, int waitMillis) throws Exception {
        var message = worker.receive(waitMillis, TimeUnit.MILLISECONDS);
        if (message == null) return false;
        require(records.add(message.getProperty("rivomesh_event_id")), "Duplicate delivery within one subscription");
        worker.acknowledge(message);
        return true;
    }

    private static void partitioned(String service, String adminUrl) throws Exception {
        String topic = "persistent://public/default/rivomesh-partitions";
        String binding = "pulsar-partitioned";
        var settings = new ConnectorProvider.Settings(service, null, null, null, List.of(), Set.of("sales"),
                Map.of("adminUrl", adminUrl, "cluster", "standalone", "topic", topic, "partitions", "2"),
                5000, 15000, true);
        var provider = new PulsarTargetProvider();
        provider.validate(settings);
        var expected = Map.of(0, List.of("schema", "begin-tx2", "row-tx2", "commit-tx2"),
                              1, List.of("schema", "begin-tx0", "row-tx0", "commit-tx0"));
        var events = List.of(event("SCHEMA", "schema", null),
                event("BEGIN", "begin-tx2", "tx2"), event("ROW", "row-tx2", "tx2"), event("COMMIT", "commit-tx2", "tx2"),
                event("BEGIN", "begin-tx0", "tx0"), event("ROW", "row-tx0", "tx0"), event("COMMIT", "commit-tx0", "tx0"));
        try (var admin = PulsarAdmin.builder().serviceHttpUrl(adminUrl).build();
             var client = PulsarClient.builder().serviceUrl(service).build()) {
            String progress, identity;
            try (var publisher = provider.open(settings, binding)) {
                require(publisher.requiresProgress() && !publisher.supportsOfflineStart(), "Partition progress policy is incorrect");
                publisher.prepare(settings.namespaces());
                var retention = admin.topicPolicies().getRetention(topic, true);
                require(retention != null && retention.getRetentionTimeInMinutes() == -1
                        && retention.getRetentionSizeInMB() == -1, "Partitioned topic retention is not applied");
                try (var a = subscribe(client, topic, "group-a");
                     var b = subscribe(client, topic, "group-a");
                     var separate = subscribe(client, topic, "group-b")) {
                    publisher.publish(events);
                    var aRecords = new HashMap<Integer, List<String>>();
                    var bRecords = new HashMap<Integer, List<String>>();
                    boolean aReceived = false, bReceived = false;
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                    while (aRecords.values().stream().mapToInt(List::size).sum() < 8 && System.nanoTime() < deadline) {
                        aReceived |= readPartitionEvent(a, aRecords, 250);
                        bReceived |= readPartitionEvent(b, aRecords, 250);
                    }
                    var expectedCopy = new HashSet<String>();
                    expected.forEach((lane, ids) -> ids.forEach(id -> expectedCopy.add(lane + "/" + id)));
                    var sharedCopy = new HashSet<String>();
                    aRecords.forEach((lane, ids) -> ids.forEach(id -> sharedCopy.add(lane + "/" + id)));
                    require(aReceived && bReceived && expectedCopy.equals(sharedCopy),
                            "Shared workers did not divide one copy: " + aRecords);
                    for (int message = 0; message < 8; message++)
                        require(readPartitionEvent(separate, bRecords, 4000), "Independent subscription missed a record");
                    require(expected.equals(bRecords), "Per-partition transaction order or schema broadcast changed: " + bRecords);
                }
                progress = publisher.confirmedProgress();
                identity = publisher.identity();
                for (String id : List.of("commit-tx2", "commit-tx0"))
                    publisher.verifyRetained(progress, Codec.sha256(identity), id, "COMMIT");
            }
            var repeat = event("COMMIT", "replay-commit", "tx2");
            for (int attempt = 0; attempt < 2; attempt++) {
                try (var publisher = provider.open(settings, binding)) {
                    publisher.resumeProgress(progress);
                    publisher.require(settings.namespaces());
                    require(identity.equals(publisher.identity()), "Broker recovery changed topic identity");
                    publisher.publish(List.of(repeat));
                    require(!progress.equals(publisher.confirmedProgress()), "Replay did not return a new native receipt");
                    publisher.verifyRetained(publisher.confirmedProgress(), Codec.sha256(identity), repeat.id, "COMMIT");
                }
            }
            try (var reader = client.newReader(Schema.BYTES).topic(topic + "-partition-0")
                    .startMessageId(MessageId.earliest).create()) {
                for (String id : expected.get(0)) require(reader.readNext(5, TimeUnit.SECONDS)
                        .getProperty("rivomesh_event_id").equals(id), "Retained history changed");
                for (int attempt = 0; attempt < 2; attempt++) {
                    var message = reader.readNext(5, TimeUnit.SECONDS);
                    require(message != null && repeat.id.equals(message.getProperty("rivomesh_event_id"))
                            && Arrays.equals(repeat.body, message.getData()), "Replay changed event ID or content");
                }
            }
            String physical = topic + "-partition-1";
            var properties = admin.topics().getProperties(physical);
            admin.topics().removeProperties(physical, "rivomesh.partition.owner");
            requirePartitionRefusal(provider, settings, binding, progress, "PULSAR_PARTITION_TOPIC_CHANGED");
            admin.topics().updateProperties(physical, properties);
            var saved = PulsarPartitionCut.decode(progress, 2);
            var entry = saved.entries()[1];
            saved.entries()[1] = new PulsarPartitionCut.Entry(entry.ledger(), entry.entry(), "00".repeat(32));
            requirePartitionRefusal(provider, settings, binding, saved.encode(), "PULSAR_PARTITION_RECEIPT_CHANGED");
            admin.topics().updatePartitionedTopic(topic, 3);
            requirePartitionRefusal(provider, settings, binding, progress, "PULSAR_PARTITION_TOPIC_CHANGED");
            admin.topics().deletePartitionedTopic(topic, true);
            try (var replacement = provider.open(settings, binding)) {
                replacement.prepare(settings.namespaces());
                require(!identity.equals(replacement.identity()), "Same-name replacement reused physical identity");
            }
            requirePartitionRefusal(provider, settings, binding, progress, "PULSAR_PARTITION_TOPIC_CHANGED");
        }
        var entries = new PulsarPartitionCut.Entry[PulsarPartitionCut.MAX_PARTITIONS];
        Arrays.fill(entries, new PulsarPartitionCut.Entry(Long.MAX_VALUE, Long.MAX_VALUE, "ab".repeat(32)));
        String maximum = new PulsarPartitionCut.Cut(UUID.randomUUID().toString(), entries).encode();
        require(maximum.length() <= 2048 && Arrays.equals(entries, PulsarPartitionCut.decode(maximum, entries.length).entries()),
                "Maximum receipt does not round trip within the journal limit");
        System.out.println("PASS MC-05 Pulsar partition order, Shared subscriptions, ACK recovery, stable replay, and ownership refusal");
    }

    private static ConfirmedPublisher.Message event(String kind, String id, String transaction) throws Exception {
        var message = new ConfirmedPublisher.Message();
        message.destination = "sales";
        message.id = id;
        message.key = transaction == null ? id : transaction;
        message.headers.put("rivomesh_kind", kind);
        var body = new TreeMap<String, String>();
        body.put("id", id);
        body.put("kind", kind);
        if (transaction != null) body.put("transactionId", transaction);
        message.body = Codec.JSON.writeValueAsBytes(body);
        return message;
    }

    private static boolean readPartitionEvent(Consumer<byte[]> consumer, Map<Integer, List<String>> records, int timeout)
            throws Exception {
        var message = consumer.receive(timeout, TimeUnit.MILLISECONDS);
        if (message == null) return false;
        int partition = org.apache.pulsar.common.naming.TopicName.getPartitionIndex(message.getTopicName());
        var events = records.computeIfAbsent(partition, unused -> new ArrayList<>());
        String id = message.getProperty("rivomesh_event_id");
        require(!events.contains(id), "Duplicate delivery to one subscription in partition " + partition);
        events.add(id);
        consumer.acknowledge(message);
        return true;
    }

    private static void requirePartitionRefusal(PulsarTargetProvider provider, ConnectorProvider.Settings settings,
                                               String binding, String progress, String code) throws Exception {
        try (var publisher = provider.open(settings, binding)) {
            publisher.resumeProgress(progress);
            try {
                publisher.prepare(settings.namespaces());
                throw new AssertionError("Initialized partitioned publisher accepted changed resources");
            } catch (SyncFailure rejected) {
                require(code.equals(rejected.code), "Unexpected partition refusal: " + rejected.code);
            }
            require(progress.equals(publisher.confirmedProgress()), "Refusal advanced confirmation progress");
        }
    }

    public static void main(String[] args)throws Exception{
        if (args.length == 3 && "shared-groups".equals(args[0])) { sharedGroups(args[1], args[2]); return; }
        if (args.length == 3 && "partitioned".equals(args[0])) { partitioned(args[1], args[2]); return; }
        if(args.length==1&&"tls".equals(args[0])){tls();return;}
        if(args.length==1&&"quorum".equals(args[0])){quorum(false);return;}
        if(args.length==1&&"secure-quorum".equals(args[0])){quorum(true);return;}
        require(Class.forName("org.slf4j.Logger").getProtectionDomain().getCodeSource().getLocation().toString().contains("rivomesh-app"),"Core logging API was replaced");
        Class.forName("io.github.rivomesh.pulsar.internal.slf4j.Logger").getMethod("atDebug");
        Class.forName("com.fasterxml.jackson.annotation.JsonProperty");Class.forName("io.github.rivomesh.pulsar.internal.jackson.annotation.JsonProperty");
        Class.forName("org.bouncycastle.jce.provider.BouncyCastleProvider");Class.forName("io.github.rivomesh.pulsar.internal.bouncycastle.jce.provider.BouncyCastleProvider");
        Exception timeout=PulsarTransport.classify(new PulsarAdminException(new java.util.concurrent.CompletionException(new java.net.SocketTimeoutException("secret-not-for-diagnostics"))));
        require(timeout instanceof PulsarTransport.Failure&&((PulsarTransport.Failure)timeout).retryable&&"PULSAR_ADMIN_TIMEOUT".equals(((PulsarTransport.Failure)timeout).code),"Wrapped client timeout mislabeled");
        Exception tls=PulsarTransport.classify(new PulsarAdminException.ConnectException(new javax.net.ssl.SSLHandshakeException("secret-not-for-diagnostics")));
        require(tls instanceof PulsarTransport.Failure&&!((PulsarTransport.Failure)tls).retryable&&"BROKER_TLS_REJECTED".equals(((PulsarTransport.Failure)tls).code),"TLS rejection treated as transient connection failure");
        Exception http=PulsarTransport.classify(new PulsarAdminException.ServerSideErrorException(null,"server error","server error",500));
        require(http instanceof PulsarTransport.Failure&&((PulsarTransport.Failure)http).retryable&&"PULSAR_ADMIN_HTTP_500".equals(((PulsarTransport.Failure)http).code),"Actual server status lost");
        PulsarTransport.Settings settings=new PulsarTransport.Settings();settings.serviceUrl="pulsar://pulsar:6650";settings.adminUrl="http://pulsar:8080";settings.cluster="standalone";settings.topic="persistent://public/default/rivomesh_"+UUID.randomUUID().toString().replace("-","");settings.requestTimeoutMillis=5000;
        PulsarTransport.Settings unreachable=new PulsarTransport.Settings();unreachable.serviceUrl=settings.serviceUrl;unreachable.adminUrl="http://127.0.0.1:9";unreachable.cluster=settings.cluster;unreachable.topic=settings.topic;unreachable.connectTimeoutMillis=500;unreachable.requestTimeoutMillis=1000;
        try{PulsarTransport.check(unreachable);throw new AssertionError("Unreachable admin accepted");}catch(PulsarTransport.Failure refused){require(refused.retryable&&Arrays.asList("PULSAR_ADMIN_CONNECT_RETRY","PULSAR_ADMIN_TIMEOUT").contains(refused.code),"Client connection failure mislabeled as HTTP: "+refused.code);}
        String binding="isolated-publication";Path marker=Paths.get(System.getenv("RIVOMESH_PULSAR_RESTART_DIR"));
        try(PulsarAdmin admin=PulsarAdmin.builder().serviceHttpUrl(settings.adminUrl).build()){
            List<String> before=admin.topics().getList("public/default");PulsarTransport.check(settings);require(before.equals(admin.topics().getList("public/default")),"Check created resources");
            try(PulsarTransport transport=new PulsarTransport(settings,binding)){
                retry(()->transport.prepare(true));transport.publish(Collections.singletonList(publication("first")));require(read(settings).equals(Collections.singletonList("first")),"Confirmed event missing");
                try(PulsarTransport other=new PulsarTransport(settings,"other-owner")){try{other.prepare(false);throw new AssertionError("Ownership was ignored");}catch(PulsarTransport.Failure denied){require("DESTINATION_ALREADY_OWNED".equals(denied.code),"Wrong ownership error");}}
                Files.write(marker.resolve("restart.request"),new byte[]{1});long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(30);while(!Files.exists(marker.resolve("restart.done"))&&System.nanoTime()<deadline)Thread.sleep(100);require(Files.exists(marker.resolve("restart.done")),"Broker restart not executed");
                retry(()->transport.publish(Collections.singletonList(publication("second"))));List<String> restored=read(settings);require(restored.contains("first")&&restored.contains("second"),"Broker restart lost confirmed history");
            }
            admin.topicPolicies().setRetention(settings.topic,new RetentionPolicies(1,1));
            long changed=System.nanoTime()+TimeUnit.SECONDS.toNanos(15);while(admin.topicPolicies().getRetention(settings.topic,true).getRetentionTimeInMinutes()!=1&&System.nanoTime()<changed)Thread.sleep(100);
            try(PulsarTransport incompatible=new PulsarTransport(settings,binding)){try{incompatible.prepare(false);throw new AssertionError("Unsafe retention was ignored");}catch(PulsarTransport.Failure denied){require("PULSAR_TOPIC_CONFIGURATION_REQUIRES_PLAN".equals(denied.code),"Wrong policy error");}}
            admin.topics().delete(settings.topic,true);
            try(PulsarTransport lost=new PulsarTransport(settings,binding)){try{lost.prepare(false);throw new AssertionError("Missing initialized topic was recreated");}catch(PulsarTransport.Failure denied){require("MESSAGE_DESTINATION_MISSING_REBUILD_REQUIRED".equals(denied.code),"Wrong missing-resource error");}}require(!admin.topics().getList("public/default").contains(settings.topic),"Deleted topic was recreated");
            System.out.println("PULSAR_TRANSPORT_ACCEPTED: private SDK, read-only check, binding, confirmation, broker restart, retention refusal, lost-topic protection");
        }finally{/* Compose removes this test's isolated broker storage. */}
    }
}
