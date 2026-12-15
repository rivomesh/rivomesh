package io.github.rivomesh.transport.pulsar;

import io.github.rivomesh.api.BrokerCa;

import org.apache.pulsar.client.admin.*;
import org.apache.pulsar.client.admin.TopicPolicies;
import org.apache.pulsar.client.api.*;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.common.policies.data.*;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/** Java-only boundary; SDK logging, crypto, protobuf and Jackson annotations are shaded privately. */
public final class PulsarTransport implements AutoCloseable {
    public static final String OWNER="rivomesh.owner",PROVISION="rivomesh.provision";
    public static final String OFFLINE_INSTANCE="rivomesh.offline.instance";
    private static final String PARTITION_INSTANCE = "rivomesh.partition.instance";
    private static final String PARTITION_OWNER = "rivomesh.partition.owner";
    public static final class Settings {
        public String serviceUrl,adminUrl,cluster,topic,token,tlsTrustCertsFilePath,listenerName;
        public int connectTimeoutMillis=5000,requestTimeoutMillis=10000,replicas=1;
        public boolean dedicatedTopic;
        public int partitions;

        public static boolean configuredTopic(String topic){
            return topic!=null&&topic.matches("persistent://[A-Za-z0-9][A-Za-z0-9_-]{0,62}/[A-Za-z0-9][A-Za-z0-9_-]{0,62}/[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                    &&!topic.contains("-partition-");
        }
        public static String dedicatedTopic(String configuredTopic,String binding){
            if(!configuredTopic(configuredTopic)||binding==null||!binding.matches("rivomesh:[a-f0-9]{64}"))
                throw new IllegalArgumentException("PULSAR_DEDICATED_TOPIC_INVALID");
            int local=configuredTopic.lastIndexOf('/');
            return configuredTopic.substring(0,local+1)+"_rm_subscription_"+binding.substring("rivomesh:".length());
        }
        public static boolean validPartitionCount(int count) {
            return count == 0 || count >= 2 && count <= PulsarPartitionCut.MAX_PARTITIONS;
        }

        public static boolean validListenerName(String name) {
            return name != null && name.length() <= 128 && (name.matches("[A-Za-z0-9][A-Za-z0-9._-]*")
                    || name.matches("custom:[A-Za-z0-9][A-Za-z0-9-]*/[A-Za-z0-9][A-Za-z0-9-]*/[A-Za-z0-9][A-Za-z0-9-]*"));
        }
    }
    public static final class Publication {
        public String id,channel,key;
        public byte[] body;
        public int partition;
        public Map<String,String> headers=new LinkedHashMap<>();
    }
    public static final class Failure extends Exception {
        public final String code;public final boolean retryable;
        Failure(String code,boolean retryable,Throwable cause){super(code,cause);this.code=code;this.retryable=retryable;}
    }
    private final Settings settings;
    private final String binding,namespace,topic;
    private final PulsarAdmin admin;
    private final PulsarClient client;
    private Producer<byte[]> producer;
    private final Map<Integer, Producer<byte[]>> partitionProducers = new HashMap<>();
    private PulsarPartitionCut.Cut partitionCut;
    private String partitionInstance;
    private boolean verified;
    private String confirmed;
    private String offlineInstance;
    public PulsarTransport(Settings settings,String binding)throws Exception{
        this.settings=settings;
        this.binding=binding;
        validate(settings);
        topic=settings.dedicatedTopic&&binding!=null?Settings.dedicatedTopic(settings.topic,binding):settings.topic;
        String[] parts=topic.substring("persistent://".length()).split("/");
        namespace=parts[0]+"/"+parts[1];
        admin=admin(settings.adminUrl,settings);
        try{
            client=client(settings);
        }catch(Exception failure){admin.close();throw classify(failure);}
    }
    static PulsarClient client(Settings settings)throws Exception{
        ClientBuilder builder=PulsarClient.builder().serviceUrl(settings.serviceUrl)
                    .connectionTimeout(settings.connectTimeoutMillis,TimeUnit.MILLISECONDS)
                    .operationTimeout(settings.requestTimeoutMillis,TimeUnit.MILLISECONDS)
                    .lookupTimeout(settings.requestTimeoutMillis,TimeUnit.MILLISECONDS)
                    .enableTlsHostnameVerification(true).allowTlsInsecureConnection(false)
                    .ioThreads(1).listenerThreads(1).statsInterval(0,TimeUnit.SECONDS)
                    .memoryLimit(16,org.apache.pulsar.client.api.SizeUnit.MEGA_BYTES);
        if(settings.token!=null&&!settings.token.isEmpty())builder.authentication(AuthenticationFactory.token(settings.token));
        if(settings.tlsTrustCertsFilePath!=null)builder.tlsTrustCertsFilePath(BrokerCa.resolve(settings.tlsTrustCertsFilePath));
        if(settings.listenerName!=null)builder.listenerName(settings.listenerName);
        return builder.build();
    }
    /** Completes the broker protocol handshake without a topic lookup or producer. */
    public static void checkConnection(Settings settings) throws Exception {
        try (var client = (PulsarClientImpl) client(settings)) {
            client.getConnectionToServiceUrl().get(settings.requestTimeoutMillis, TimeUnit.MILLISECONDS);
        } catch (Exception failure) {
            throw classify(failure);
        }
    }
    static void validate(Settings s)throws Failure{
        if(s==null||!Settings.configuredTopic(s.topic)||s.cluster==null||!s.cluster.matches("[A-Za-z0-9][A-Za-z0-9_-]{0,127}")||s.replicas<1||s.replicas>5||s.connectTimeoutMillis<100||s.connectTimeoutMillis>120000||s.requestTimeoutMillis<100||s.requestTimeoutMillis>120000)throw new IllegalArgumentException("PULSAR_CONFIG_INVALID");
        if (!Settings.validPartitionCount(s.partitions)) throw new IllegalArgumentException("PULSAR_PARTITION_COUNT_INVALID");
        if (s.partitions != 0 && s.dedicatedTopic)
            throw new IllegalArgumentException("PULSAR_PARTITION_PROFILE_INCOMPATIBLE");
        if(s.listenerName!=null&&!validListenerName(s.listenerName))
            throw new IllegalArgumentException("PULSAR_LISTENER_NAME_INVALID");
        URI service=URI.create(s.serviceUrl),http=URI.create(s.adminUrl);if(!Arrays.asList("pulsar","pulsar+ssl").contains(service.getScheme())||!Arrays.asList("http","https").contains(http.getScheme())||service.getHost()==null||http.getHost()==null||service.getUserInfo()!=null||http.getUserInfo()!=null||service.getQuery()!=null||http.getQuery()!=null||service.getFragment()!=null||http.getFragment()!=null||service.getPath()!=null&&!service.getPath().isEmpty()||http.getPath()!=null&&!http.getPath().isEmpty()&&!http.getPath().equals("/")||service.getScheme().equals("pulsar+ssl")!=http.getScheme().equals("https"))throw new IllegalArgumentException("PULSAR_ENDPOINT_INVALID");
        if(s.tlsTrustCertsFilePath!=null){
            Path ca;
            try{
                ca=Paths.get(BrokerCa.resolve(s.tlsTrustCertsFilePath));
                if(!ca.isAbsolute()||!service.getScheme().equals("pulsar+ssl"))throw new IllegalArgumentException();
            }catch(IllegalArgumentException invalid){throw reject("PULSAR_TLS_TRUST_CONFIG_INVALID");}
            if(!Files.isRegularFile(ca)||!Files.isReadable(ca))throw reject("PULSAR_TLS_TRUST_FILE_UNAVAILABLE");
        }
    }
    static PulsarAdmin admin(String url,Settings settings)throws Exception{
        try{
        PulsarAdminBuilder builder=PulsarAdmin.builder().serviceHttpUrl(url).connectionTimeout(settings.connectTimeoutMillis,TimeUnit.MILLISECONDS).readTimeout(settings.requestTimeoutMillis,TimeUnit.MILLISECONDS).requestTimeout(settings.requestTimeoutMillis,TimeUnit.MILLISECONDS).enableTlsHostnameVerification(true).allowTlsInsecureConnection(false);
        if(settings.token!=null&&!settings.token.isEmpty())builder.authentication(AuthenticationFactory.token(settings.token));
        if(settings.tlsTrustCertsFilePath!=null)builder.tlsTrustCertsFilePath(BrokerCa.resolve(settings.tlsTrustCertsFilePath));
        return builder.build();
        }catch(Exception failure){throw classify(failure);}
    }
    private static Failure reject(String code){return new Failure(code,false,null);}
    public static boolean validListenerName(String name){
        return Settings.validListenerName(name);
    }
    /** Read capabilities only; no producers, topics, subscriptions or policies are created. */
    public static void check(Settings settings)throws Exception{try(PulsarTransport transport=new PulsarTransport(settings,null)){transport.capabilities();}}
    private void capabilities()throws Exception{
        try{
            if(!admin.clusters().getClusters().contains(settings.cluster))throw reject("PULSAR_CLUSTER_NOT_FOUND");
            List<String> clusters=admin.namespaces().getNamespaceReplicationClusters(namespace);if(clusters.size()!=1||!clusters.contains(settings.cluster))throw reject("PULSAR_GEO_REPLICATION_REQUIRES_PLAN");
            AutoTopicCreationOverride override=admin.namespaces().getAutoTopicCreation(namespace);if(override!=null&&override.isAllowAutoTopicCreation())throw reject("PULSAR_AUTO_CREATION_MUST_BE_DISABLED");
            List<String> brokers=admin.brokers().getActiveBrokers(settings.cluster);if(brokers.isEmpty())throw new Failure("PULSAR_BROKER_UNAVAILABLE",true,null);if(brokers.size()>1000)throw reject("PULSAR_BROKER_INVENTORY_LIMIT");
            String scheme=URI.create(settings.adminUrl).getScheme();
            for(String broker:brokers){
                URI address=URI.create(broker.contains("://")?broker:scheme+"://"+broker);if(!scheme.equals(address.getScheme())||address.getHost()==null||address.getUserInfo()!=null||address.getQuery()!=null||address.getFragment()!=null)throw reject("PULSAR_BROKER_ADMIN_ENDPOINT_REJECTED");
                try(PulsarAdmin node=admin(address.toString(),settings)){
                    Map<String,String> runtime=node.brokers().getRuntimeConfigurations();if(!"false".equals(runtime.get("allowAutoTopicCreation")))throw reject("PULSAR_AUTO_CREATION_MUST_BE_DISABLED");
                    if(!"false".equals(runtime.get("brokerDeleteInactiveTopicsEnabled")))throw reject("PULSAR_INACTIVE_DELETION_MUST_BE_DISABLED");
                    if(!"true".equals(runtime.get("topicLevelPoliciesEnabled")))throw reject("PULSAR_TOPIC_POLICIES_REQUIRED");
                }
            }
        }catch(Exception failure){throw classify(failure);}
    }
    public void prepare(boolean allowCreate)throws Exception{
        prepare(allowCreate,false);
    }
    public void prepareOfflineStart()throws Exception{
        prepare(true,true);
    }
    private void prepare(boolean allowCreate,boolean offlineStart)throws Exception{
        if(verified)return;if(binding==null)throw new IllegalStateException("PUBLICATION_BINDING_REQUIRED");
        boolean instanceRequired=offlineStart||settings.dedicatedTopic;
        try{
            capabilities();
            if (settings.partitions != 0) {
                if (offlineStart) throw reject("PULSAR_PARTITION_PROFILE_INCOMPATIBLE");
                preparePartitioned(allowCreate);
                verified = true;
                return;
            }
            Map<String,String> properties;
            try{properties=admin.topics().getProperties(topic);}
            catch(PulsarAdminException.NotFoundException absent){
                if(!allowCreate||confirmed!=null)throw reject("MESSAGE_DESTINATION_MISSING_REBUILD_REQUIRED");Map<String,String> initial=new HashMap<>();initial.put(OWNER,binding);initial.put(PROVISION,"BUILDING_V1");
                if(instanceRequired)initial.put(OFFLINE_INSTANCE,UUID.randomUUID().toString());
                try{admin.topics().createNonPartitionedTopic(topic,initial);}catch(PulsarAdminException.ConflictException raced){/* Re-read binding; never adopt another publisher's topic. */}
                properties=admin.topics().getProperties(topic);
            }
            if(!binding.equals(properties.get(OWNER)))throw reject(properties.containsKey(OWNER)?"DESTINATION_ALREADY_OWNED":"MESSAGE_DESTINATION_UNOWNED_REQUIRES_PLAN");
            offlineInstance=properties.get(OFFLINE_INSTANCE);
            if(instanceRequired&&offlineInstance==null)throw reject("PULSAR_OFFLINE_TOPIC_REQUIRES_PLAN");
            if(offlineInstance!=null)requireOfflineBroker();
            if(admin.topics().getPartitionedTopicMetadata(topic).partitions!=0)throw reject("PULSAR_SINGLE_TOPIC_REQUIRED");
            TopicPolicies policies=admin.topicPolicies();boolean building="BUILDING_V1".equals(properties.get(PROVISION));
            if(building){
                if(!allowCreate||confirmed!=null)throw reject("PULSAR_PROVISIONING_INCOMPLETE");
                configurePolicies(policies);
            }else if(!"READY_V1".equals(properties.get(PROVISION)))throw reject("PULSAR_TOPIC_CONFIGURATION_REQUIRES_PLAN");
            try{verifyPolicies(policies);}catch(Failure policy){if(building)throw new Failure("PULSAR_POLICY_PROPAGATION_PENDING",true,policy);throw policy;}
            if(building){Map<String,String> complete=new HashMap<>(properties);complete.put(PROVISION,"READY_V1");admin.topics().updateProperties(topic,complete);}
            if(instanceRequired&&allowCreate&&confirmed==null
                    &&(!(admin.topics().getLastMessageId(topic) instanceof MessageIdAdv last)||last.getEntryId()!=-1))
                throw reject("PULSAR_OFFLINE_START_REQUIRES_EMPTY_TOPIC");
            verifyConfirmedProgress();
            producer = openProducer(topic, settings.dedicatedTopic);
            verified=true;
        }catch(Exception failure){throw classify(failure);}
    }
    private void preparePartitioned(boolean allowCreate) throws Exception {
        var topics = admin.topics();
        Map<String, String> properties;
        try {
            properties = topics.getProperties(topic);
        } catch (PulsarAdminException.NotFoundException missing) {
            if (!allowCreate || partitionCut != null) throw reject("MESSAGE_DESTINATION_MISSING_REBUILD_REQUIRED");
            try {
                topics.createPartitionedTopic(topic, settings.partitions,
                        Map.of(OWNER, binding, PROVISION, "BUILDING_V1", PARTITION_INSTANCE, UUID.randomUUID().toString()));
            } catch (PulsarAdminException.ConflictException raced) {
                // Verify the original ownership before using the competing create.
            }
            properties = topics.getProperties(topic);
        }
        requirePartitionRoot(properties);
        String found = properties.get(PARTITION_INSTANCE);
        if (partitionCut != null && !partitionCut.instance().equals(found)) throw partitionChanged();
        partitionInstance = found;

        boolean building = "BUILDING_V1".equals(properties.get(PROVISION));
        if (building) {
            if (!allowCreate || partitionCut != null) throw reject("PULSAR_PROVISIONING_INCOMPLETE");
            topics.createMissedPartitions(topic);
            configurePolicies(admin.topicPolicies());
            for (int index = 0; index < settings.partitions; index++) {
                String physical = physicalTopic(index);
                if (!emptyPartition(physical)) throw reject("PULSAR_PARTITION_TOPIC_NONEMPTY");
                Map<String, String> marker = Map.of(PARTITION_OWNER, partitionOwner(index));
                topics.updateProperties(physical, marker);
            }
        }
        try {
            verifyPolicies(admin.topicPolicies());
        } catch (Failure invalid) {
            if (building) throw new Failure("PULSAR_POLICY_PROPAGATION_PENDING", true, invalid);
            throw invalid;
        }
        if (building) topics.updateProperties(topic, Map.of(OWNER, binding, PROVISION, "READY_V1", PARTITION_INSTANCE, partitionInstance));
        verifyPartitionResources();
        if (partitionCut != null) readPartitionCut(partitionCut);
    }

    private void configurePolicies(TopicPolicies policies) throws Exception {
        policies.setRetention(topic,new RetentionPolicies(-1,-1));policies.setMessageTTL(topic,0);policies.setInactiveTopicPolicies(topic,new InactiveTopicPolicies(InactiveTopicDeleteMode.delete_when_no_subscriptions,0,false));
        policies.setPersistence(topic,new PersistencePolicies(settings.replicas,settings.replicas,settings.replicas,0));
        policies.setBacklogQuota(topic,BacklogQuota.builder().limitSize(-1).limitTime(-1).retentionPolicy(BacklogQuota.RetentionPolicy.producer_exception).build(),BacklogQuota.BacklogQuotaType.destination_storage);
        policies.setBacklogQuota(topic,BacklogQuota.builder().limitSize(-1).limitTime(-1).retentionPolicy(BacklogQuota.RetentionPolicy.producer_exception).build(),BacklogQuota.BacklogQuotaType.message_age);
    }

    private Producer<byte[]> openProducer(String target, boolean exclusive) throws Exception {
        var builder = client.newProducer(Schema.BYTES).topic(target).enableBatching(false).enableChunking(false)
                .maxPendingMessages(100).blockIfQueueFull(false).sendTimeout(settings.requestTimeoutMillis, TimeUnit.MILLISECONDS);
        if (exclusive) builder.accessMode(ProducerAccessMode.Exclusive);
        return builder.create();
    }

    private boolean emptyPartition(String physical) throws Exception {
        return admin.topics().getLastMessageId(physical) instanceof MessageIdAdv id && id.getEntryId() == -1;
    }

    private String physicalTopic(int partition) {
        return topic + "-partition-" + partition;
    }

    private String partitionOwner(int partition) {
        return partitionInstance + ":" + partition;
    }

    private void requirePartitionRoot(Map<String, String> properties) throws Exception {
        String provision = properties.get(PROVISION);
        if (!binding.equals(properties.get(OWNER))) {
            if (partitionCut != null) throw partitionChanged();
            throw reject(properties.containsKey(OWNER) ? "DESTINATION_ALREADY_OWNED" : "MESSAGE_DESTINATION_UNOWNED_REQUIRES_PLAN");
        }
        if (!("READY_V1".equals(provision) || "BUILDING_V1".equals(provision))
                || !PulsarPartitionCut.validInstance(properties.get(PARTITION_INSTANCE))
                || admin.topics().getPartitionedTopicMetadata(topic).partitions != settings.partitions) throw partitionChanged();
    }

    private void verifyPartitionResources() throws Exception {
        var topics = admin.topics();
        try {
            Map<String, String> root = topics.getProperties(topic);
            requirePartitionRoot(root);
            if (!"READY_V1".equals(root.get(PROVISION)) || !partitionInstance.equals(root.get(PARTITION_INSTANCE)))
                throw partitionChanged();
            var properties = new ArrayList<CompletableFuture<Map<String, String>>>(settings.partitions);
            for (int index = 0; index < settings.partitions; index++)
                properties.add(topics.getPropertiesAsync(physicalTopic(index)));
            for (int index = 0; index < settings.partitions; index++) {
                if (!partitionOwner(index).equals(await(properties.get(index)).get(PARTITION_OWNER)))
                    throw partitionChanged();
            }
        } catch (PulsarAdminException.NotFoundException missing) {
            throw partitionChanged();
        }
    }

    private static Failure partitionChanged() {
        return reject("PULSAR_PARTITION_TOPIC_CHANGED");
    }

    private void requireOfflineBroker()throws Exception{
        if(settings.replicas!=1||!offlineInstance.matches("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}")
                ||admin.brokers().getActiveBrokers(settings.cluster).size()!=1
                ||!URI.create(settings.serviceUrl).equals(URI.create(admin.lookups().lookupTopic(topic))))
            throw reject("PULSAR_OFFLINE_DIRECT_BROKER_REQUIRED");
    }
    private void verifyPolicies(TopicPolicies policies)throws Exception{
        RetentionPolicies retention=policies.getRetention(topic,true);Integer ttl=policies.getMessageTTL(topic,true);InactiveTopicPolicies inactive=policies.getInactiveTopicPolicies(topic,true);PersistencePolicies persistence=policies.getPersistence(topic,true);
        if(retention==null||retention.getRetentionTimeInMinutes()!=-1||retention.getRetentionSizeInMB()!=-1||ttl==null||ttl!=0||inactive==null||inactive.isDeleteWhileInactive()||persistence==null||persistence.getBookkeeperAckQuorum()<settings.replicas||persistence.getBookkeeperWriteQuorum()<persistence.getBookkeeperAckQuorum()||persistence.getBookkeeperEnsemble()<persistence.getBookkeeperWriteQuorum())throw reject("PULSAR_TOPIC_CONFIGURATION_REQUIRES_PLAN");
        Map<BacklogQuota.BacklogQuotaType,BacklogQuota> quotas=policies.getBacklogQuotaMap(topic,true);if(quotas==null||quotas.isEmpty())throw reject("PULSAR_BACKLOG_POLICY_REQUIRES_PLAN");for(BacklogQuota quota:quotas.values())if(quota.getPolicy()==BacklogQuota.RetentionPolicy.consumer_backlog_eviction)throw reject("PULSAR_BACKLOG_POLICY_REQUIRES_PLAN");
    }
    public void publish(List<Publication> messages) throws Exception {
        if (!verified) throw new IllegalStateException("PUBLICATION_NOT_PREPARED");
        if (messages.isEmpty()) return;
        try {
            if (settings.partitions != 0) {
                publishPartitioned(messages);
                return;
            }
            if (offlineInstance != null && confirmed == null) verifyOriginalTopic();
            verifyConfirmedProgress();
            String progress = null;
            for (Publication message : messages) {
                var nativeId = send(producer, message);
                if (!singleEntry(nativeId)) throw reject("PULSAR_RECOVERY_PUBLICATION_UNCERTAIN");
                progress = "PULSAR_V1:" + nativeId.getLedgerId() + ":" + nativeId.getEntryId() + ":" + hash(message.body);
            }
            if (offlineInstance != null) readRetained(parseProgress(progress));
            confirmed = progress;
        } catch (Exception failure) {
            throw classify(failure);
        }
    }

    private static MessageIdAdv send(Producer<byte[]> producer, Publication message) throws Exception {
        Map<String, String> properties = new LinkedHashMap<>(message.headers);
        properties.put("rivomesh_event_id", message.id);
        properties.put("rivomesh_channel", message.channel);
        var builder = producer.newMessage().properties(properties).value(message.body);
        if (message.key != null) builder.key(message.key);
        if (!(builder.send() instanceof MessageIdAdv nativeId))
            throw reject("PULSAR_RECOVERY_PUBLICATION_UNCERTAIN");
        return nativeId;
    }

    private void publishPartitioned(List<Publication> messages) throws Exception {
        verifyPartitionResources();
        if (partitionCut != null) readPartitionCut(partitionCut);
        var next = partitionCut == null ? new PulsarPartitionCut.Entry[settings.partitions] : partitionCut.entries().clone();
        for (Publication message : messages) {
            if (message.partition == -1) {
                for (int partition = 0; partition < settings.partitions; partition++)
                    next[partition] = sendPartition(message, partition, next[partition]);
            } else {
                if (message.partition < 0 || message.partition >= settings.partitions)
                    throw reject("PULSAR_PARTITION_ROUTE_INVALID");
                next[message.partition] = sendPartition(message, message.partition, next[message.partition]);
            }
        }
        verifyPartitionResources();
        partitionCut = new PulsarPartitionCut.Cut(partitionInstance, next);
    }

    private PulsarPartitionCut.Entry sendPartition(Publication message, int partition,
                                                  PulsarPartitionCut.Entry previous) throws Exception {
        var active = partitionProducers.get(partition);
        if (active == null) {
            active = openProducer(physicalTopic(partition), true);
            partitionProducers.put(partition, active);
        }
        var position = send(active, message);
        long ledger = position.getLedgerId(), entry = position.getEntryId();
        if (!entryBelongsTo(position, partition)
                || previous != null && (ledger < previous.ledger() || ledger == previous.ledger() && entry <= previous.entry()))
            throw reject("PULSAR_PARTITION_RECEIPT_CHANGED");
        return new PulsarPartitionCut.Entry(ledger, entry, hash(message.body));
    }

    private static boolean entryBelongsTo(MessageIdAdv position, int partition) {
        return position.getLedgerId() >= 0 && position.getEntryId() >= 0 && position.getBatchIndex() == -1
                && (position.getPartitionIndex() == partition || position.getPartitionIndex() == -1);
    }

    private List<Message<byte[]>> readPartitionCut(PulsarPartitionCut.Cut cut) throws Exception {
        var messages = new ArrayList<Message<byte[]>>();
        var reads = new TreeMap<Integer, CompletableFuture<Message<byte[]>>>();
        var topics = admin.topics();
        for (int partition = 0; partition < cut.entries().length; partition++) {
            var receipt = cut.entries()[partition];
            if (receipt != null)
                reads.put(partition, topics.getMessageByIdAsync(physicalTopic(partition), receipt.ledger(), receipt.entry()));
        }
        for (var read : reads.entrySet()) {
            int partition = read.getKey();
            var receipt = cut.entries()[partition];
            try {
                var record = await(read.getValue());
                if (record == null || !(record.getMessageId() instanceof MessageIdAdv id) || !entryBelongsTo(id, partition)
                        || id.getLedgerId() != receipt.ledger() || id.getEntryId() != receipt.entry()
                        || record.getData() == null || !receipt.digest().equals(hash(record.getData())))
                    throw reject("PULSAR_PARTITION_RECEIPT_CHANGED");
                messages.add(record);
            } catch (PulsarAdminException.NotFoundException missing) {
                throw reject("PULSAR_PARTITION_RECEIPT_CHANGED");
            }
        }
        return messages;
    }

    private static <T> T await(CompletableFuture<T> request) throws Exception {
        try {
            return request.get();
        } catch (ExecutionException failed) {
            if (failed.getCause() instanceof Exception cause) throw cause;
            throw failed;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw interrupted;
        }
    }

    public String identity(){return verified?topicIdentity():null;}
    public String confirmedProgress() {
        return settings.partitions == 0 ? confirmed : partitionCut == null ? null : partitionCut.encode();
    }
    public void resumeProgress(String progress) throws Failure {
        if (settings.partitions != 0) {
            try { partitionCut = progress == null ? null : PulsarPartitionCut.decode(progress, settings.partitions); }
            catch (IllegalArgumentException invalid) { throw reject("PULSAR_PARTITION_RECEIPT_CHANGED"); }
        } else {
            if (progress != null) parseProgress(progress);
            confirmed = progress;
        }
    }
    private String topicIdentity(){
        if (settings.partitions != 0)
            return "PULSAR_PARTITIONED_V1:" + settings.cluster + ":" + topic + ":" + binding + ":" + partitionInstance + ":" + settings.partitions;
        String identity="PULSAR_TOPIC_V1:"+settings.cluster+":"+topic+":"+binding;
        return offlineInstance==null?identity:identity+":"+offlineInstance;
    }
    private static String hash(byte[] bytes){
        try{return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));}
        catch(NoSuchAlgorithmException impossible){throw new IllegalStateException(impossible);}
    }
    private static boolean singleEntry(MessageIdAdv id){
        return id.getLedgerId()>=0&&id.getEntryId()>=0&&id.getPartitionIndex()==-1&&id.getBatchIndex()==-1;
    }
    private static String[] parseProgress(String progress)throws Failure{
        if(progress==null||!progress.matches("PULSAR_V1:[0-9]{1,19}:[0-9]{1,19}:[a-f0-9]{64}"))
            throw reject("PULSAR_RECOVERY_PUBLICATION_UNCERTAIN");
        return progress.split(":",4);
    }
    private void verifyOriginalTopic()throws Exception{
        Map<String,String> properties=admin.topics().getProperties(topic);
        if(!binding.equals(properties.get(OWNER))||!"READY_V1".equals(properties.get(PROVISION))
                ||admin.topics().getPartitionedTopicMetadata(topic).partitions!=0)
            throw reject("PULSAR_RECOVERY_PUBLICATION_UNCERTAIN");
        if(offlineInstance!=null&&!offlineInstance.equals(properties.get(OFFLINE_INSTANCE)))
            throw reject("PULSAR_RECOVERY_PUBLICATION_UNCERTAIN");
    }
    private Message<byte[]> readRetained(String[] receipt)throws Exception{
        try{
            long ledger=Long.parseLong(receipt[1]),entry=Long.parseLong(receipt[2]);
            verifyOriginalTopic();
            Message<byte[]> message=admin.topics().getMessageById(topic,ledger,entry);
            if(message==null||!(message.getMessageId() instanceof MessageIdAdv nativeId)||!singleEntry(nativeId)
                    ||nativeId.getLedgerId()!=ledger||nativeId.getEntryId()!=entry
                    ||message.getData()==null||!hash(message.getData()).equals(receipt[3]))
                throw reject("PULSAR_RECOVERY_PUBLICATION_UNCERTAIN");
            verifyOriginalTopic();
            return message;
        }catch(PulsarAdminException.NotFoundException|NumberFormatException missing){
            throw reject("PULSAR_RECOVERY_PUBLICATION_UNCERTAIN");
        }
    }
    private void verifyConfirmedProgress()throws Exception{
        if(confirmed!=null)readRetained(parseProgress(confirmed));
    }
    public String verifyRetained(String progress,String event,String kind)throws Exception{
        try{
            if (settings.partitions != 0) {
                resumeProgress(progress);
                if (partitionCut == null) throw reject("PULSAR_PARTITION_RECEIPT_CHANGED");
                capabilities();
                partitionInstance = partitionCut.instance();
                verifyPartitionResources();
                verifyPolicies(admin.topicPolicies());
                boolean found = readPartitionCut(partitionCut).stream().anyMatch(message ->
                        event.equals(message.getProperty("rivomesh_event_id")) && kind.equals(message.getProperty("rivomesh_kind")));
                if (!found) throw reject("PULSAR_PARTITION_RECEIPT_CHANGED");
                verifyPartitionResources();
                return topicIdentity();
            }
            String[] receipt=parseProgress(progress);
            capabilities();
            offlineInstance=admin.topics().getProperties(topic).get(OFFLINE_INSTANCE);
            if(offlineInstance!=null)requireOfflineBroker();
            verifyPolicies(admin.topicPolicies());
            Message<byte[]> message=readRetained(receipt);
            if(!event.equals(message.getProperty("rivomesh_event_id"))
                    ||!kind.equals(message.getProperty("rivomesh_kind")))
                throw reject("PULSAR_RECOVERY_PUBLICATION_UNCERTAIN");
            return topicIdentity();
        }catch(PulsarAdminException.NotFoundException missing){
            throw reject("PULSAR_RECOVERY_PUBLICATION_UNCERTAIN");
        }catch(Exception failure){throw classify(failure);}
    }
    static Exception classify(Exception failure){
        if(failure instanceof Failure)return failure;
        if(failure instanceof PulsarAdminException){
            // Generic SDK wrappers default to 500 even without an HTTP response.
            boolean timeout=false,connection=false,authentication=false,tls=false;
            Set<Throwable> seen=Collections.newSetFromMap(new IdentityHashMap<Throwable,Boolean>());
            for(Throwable cause=failure;cause!=null&&seen.size()<16&&seen.add(cause);cause=cause.getCause()){
                timeout|=cause instanceof PulsarAdminException.TimeoutException||cause instanceof java.util.concurrent.TimeoutException||cause instanceof java.net.SocketTimeoutException;
                connection|=cause instanceof PulsarAdminException.ConnectException||cause instanceof java.net.ConnectException||cause instanceof java.net.UnknownHostException||cause instanceof java.net.SocketException;
                authentication|=cause instanceof PulsarAdminException.GettingAuthenticationDataException;
                tls|=cause instanceof javax.net.ssl.SSLException;
            }
            if(authentication)return new Failure("BROKER_AUTHENTICATION_REJECTED",false,failure);
            if(tls)return new Failure("BROKER_TLS_REJECTED",false,failure);
            if(timeout)return new Failure("PULSAR_ADMIN_TIMEOUT",true,failure);
            if(connection)return new Failure("PULSAR_ADMIN_CONNECT_RETRY",true,failure);
            PulsarAdminException adminFailure=(PulsarAdminException)failure;int code=adminFailure.getStatusCode();
            if(failure.getClass()==PulsarAdminException.class&&adminFailure.getHttpError()==null)return new Failure("PULSAR_ADMIN_REQUEST_FAILED",code>=500,failure);
            return new Failure(code==401||code==403?"BROKER_AUTHENTICATION_REJECTED":code==404?"MESSAGE_DESTINATION_MISSING_REBUILD_REQUIRED":"PULSAR_ADMIN_HTTP_"+code,code==408||code==409||code==429||code>=500,failure);
        }
        if(failure instanceof PulsarClientException){boolean retry=PulsarClientException.isRetriableError(failure)&&!(failure instanceof PulsarClientException.AuthenticationException);return new Failure(failure instanceof PulsarClientException.TopicDoesNotExistException?"MESSAGE_DESTINATION_MISSING_REBUILD_REQUIRED":retry?"PULSAR_RETRY":"PULSAR_PUBLICATION_REJECTED",retry,failure);}
        return failure;
    }
    @Override public void close()throws Exception{Exception problem=null;try{if(producer!=null)producer.close();}catch(Exception failure){problem=failure;}try{client.close();}catch(Exception failure){if(problem==null)problem=failure;else problem.addSuppressed(failure);}finally{admin.close();}if(problem!=null)throw classify(problem);}
}
