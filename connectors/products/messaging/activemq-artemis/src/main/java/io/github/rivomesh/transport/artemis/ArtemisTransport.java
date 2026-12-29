package io.github.rivomesh.transport.artemis;

import org.apache.activemq.artemis.api.core.*;
import org.apache.activemq.artemis.api.core.client.*;
import org.apache.activemq.artemis.api.core.management.ManagementHelper;
import org.apache.activemq.artemis.core.remoting.impl.netty.NettyConnectorFactory;
import org.apache.activemq.artemis.core.remoting.impl.netty.TransportConstants;
import javax.json.*;
import java.io.StringReader;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.*;

/** Java-8 Core protocol boundary. Management uses a temporary, non-durable reply channel. */
public final class ArtemisTransport implements AutoCloseable {
    public static final class Settings {
        public String ca,url,username,password,queuePrefix,brokerName,multicastAddress;
        public int connectTimeoutMillis=5000,requestTimeoutMillis=10000,maxMessageBytes=1024*1024;
    }
    public static final class Publication {public String id,channel,key;public byte[] body;public Map<String,String> headers=new LinkedHashMap<>();}
    public static final class Failure extends Exception {
        public final String code;public final boolean retryable;
        Failure(String code,boolean retryable,Throwable cause){super(code,cause);this.code=code;this.retryable=retryable;}
    }
    private final Settings settings;private final String binding,queue;
    private final ServerLocator locator;private final ClientSessionFactory factory;
    private final ClientSession management,data;private final ClientRequestor requestor;
    private ClientProducer producer;private boolean verified;private String identity;
    private long confirmedMessageId=-1;private String confirmedEventId,confirmedHash;
    public void resumeProgress(String progress)throws Exception{
        if(verified||confirmedMessageId>=0)throw new IllegalStateException("ARTEMIS_PROGRESS_ALREADY_ACTIVE");if(progress==null)return;
        try{String[] fields=progress.split(":",-1);if(fields.length!=5||!"ARTEMIS_RECORD_V1".equals(fields[0])||!queue.equals(fields[1])||!fields[4].matches("[a-f0-9]{64}"))throw new IllegalArgumentException();long nativeId=Long.parseLong(fields[2]);String eventId=new String(Base64.getUrlDecoder().decode(fields[3]),StandardCharsets.UTF_8);if(nativeId<=0||eventId.isEmpty()||eventId.length()>512||!Base64.getUrlEncoder().withoutPadding().encodeToString(eventId.getBytes(StandardCharsets.UTF_8)).equals(fields[3]))throw new IllegalArgumentException();confirmedMessageId=nativeId;confirmedEventId=eventId;confirmedHash=fields[4];}
        catch(Exception invalid){throw reject("ARTEMIS_PROGRESS_INVALID");}
    }
    public String confirmedProgress(){return confirmedHash==null?null:"ARTEMIS_RECORD_V1:"+queue+":"+confirmedMessageId+":"+Base64.getUrlEncoder().withoutPadding().encodeToString(confirmedEventId.getBytes(StandardCharsets.UTF_8))+":"+confirmedHash;}
    private static String contentHash(String id,byte[] body)throws Exception{
        java.security.MessageDigest hash=java.security.MessageDigest.getInstance("SHA-256");byte[] identity=id.getBytes(StandardCharsets.UTF_8);hash.update(java.nio.ByteBuffer.allocate(4).putInt(identity.length).array());hash.update(identity);hash.update(body);StringBuilder result=new StringBuilder();for(byte value:hash.digest())result.append(String.format(Locale.ROOT,"%02x",value&255));return result.toString();
    }
    private long record(String eventId,String digest,long requiredId)throws Exception{
        String filter="rivomesh_event_id = '"+eventId.replace("'","''")+"' AND rivomesh_publication_digest = '"+digest+"'";
        try(ClientConsumer browser=data.createConsumer(queue,filter,true)){long deadline=System.nanoTime()+java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(settings.requestTimeoutMillis);do{long remaining=java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(deadline-System.nanoTime());if(remaining<=0)break;ClientMessage message=browser.receive(Math.max(1,remaining));if(message==null)break;if(requiredId>0&&message.getMessageID()!=requiredId)continue;byte[] body=new byte[message.getBodyBuffer().readableBytes()];message.getBodyBuffer().readBytes(body);if(!eventId.equals(message.getStringProperty("rivomesh_event_id"))||!digest.equals(settings.multicastAddress == null ? contentHash(eventId,body) : new String(body,StandardCharsets.UTF_8)))throw reject("ARTEMIS_CONFIRMED_HISTORY_CHANGED_REBUILD_REQUIRED");if(message.getMessageID()<=0)throw reject("ARTEMIS_NATIVE_MESSAGE_ID_REQUIRED");return message.getMessageID();}while(System.nanoTime()<deadline);}
        throw reject("ARTEMIS_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED");
    }
    private void verifyProgress()throws Exception{if(confirmedHash!=null)record(confirmedEventId,confirmedHash,confirmedMessageId);}

    public static String physicalQueue(String prefix,String binding){if(prefix==null||!prefix.matches("[A-Za-z][A-Za-z0-9_-]{0,47}")||binding==null||!binding.matches("rivomesh:[a-f0-9]{64}"))throw new IllegalArgumentException("ARTEMIS_PUBLICATION_NAME_INVALID");return prefix+"."+binding.substring(9);}
    public ArtemisTransport(Settings settings,String binding)throws Exception{
        this(settings,binding,true);
    }
    private ArtemisTransport(Settings settings,String binding,boolean autoCommitAcknowledgements)throws Exception{
        this.settings = settings;
        this.binding = binding;
        queue = binding == null ? null : physicalQueue(settings.queuePrefix, binding)
                + (settings.multicastAddress == null ? "" : ".receipts");
        URI uri=URI.create(settings.url);if(!Arrays.asList("artemis","artemiss").contains(uri.getScheme())||uri.getHost()==null||uri.getUserInfo()!=null||uri.getQuery()!=null||uri.getFragment()!=null||uri.getPath()!=null&&!uri.getPath().isEmpty()||settings.username==null||settings.username.isEmpty()||settings.password==null||settings.connectTimeoutMillis<100||settings.connectTimeoutMillis>120000||settings.requestTimeoutMillis<100||settings.requestTimeoutMillis>120000||settings.maxMessageBytes<1024||settings.maxMessageBytes>16*1024*1024)throw new IllegalArgumentException("ARTEMIS_CONFIG_INVALID");
        Map<String,Object> parameters=new HashMap<>();parameters.put("host",uri.getHost());parameters.put("port",uri.getPort()<0?61616:uri.getPort());parameters.put(TransportConstants.NETTY_CONNECT_TIMEOUT,settings.connectTimeoutMillis);parameters.put("useEpoll",false);parameters.put("useKQueue",false);parameters.put("nioRemotingThreads",1);if(uri.getScheme().equals("artemiss")){parameters.put("sslEnabled",true);parameters.put("verifyHost",true);parameters.put("trustAll",false);parameters.put("useDefaultSslContext",true);parameters.put("sslProvider","JDK");}
        // The locator has no reconnects. The native client reads this private trust store at handshake.
        java.nio.file.Path store = null;
        try {
        if (settings.ca != null && uri.getScheme().equals("artemiss")) {
            var trust = io.github.rivomesh.api.BrokerCa.trustStore(settings.ca);
            var password = java.util.UUID.randomUUID().toString();
            store = java.nio.file.Files.createTempFile("rivomesh-artemis-", ".p12");
            try (var out = java.nio.file.Files.newOutputStream(store)) { trust.store(out, password.toCharArray()); }
            parameters.put("useDefaultSslContext", false);
            parameters.put("forceSSLParameters", true);
            parameters.put("trustStoreType", "PKCS12");
            parameters.put("trustStorePath", store.toString());
            parameters.put("trustStorePassword", password);
        }
        locator=ActiveMQClient.createServerLocatorWithoutHA(new TransportConfiguration(NettyConnectorFactory.class.getName(),parameters));locator.setUseGlobalPools(false).setThreadPoolMaxSize(2).setScheduledThreadPoolMaxSize(1).setUseTopologyForLoadBalancing(false).setReconnectAttempts(0).setInitialConnectAttempts(1).setCallTimeout(settings.requestTimeoutMillis).setCallFailoverTimeout(settings.requestTimeoutMillis).setBlockOnDurableSend(true).setBlockOnNonDurableSend(true).setBlockOnAcknowledge(true).setConsumerWindowSize(0).setMinLargeMessageSize(settings.maxMessageBytes+8192);
        ClientSessionFactory opened=null;ClientSession admin=null,sender=null;ClientRequestor requests=null;
        try{opened=locator.createSessionFactory();admin=opened.createSession(settings.username,settings.password,false,true,true,false,0);admin.start();requests=new ClientRequestor(admin,"activemq.management");sender=opened.createSession(settings.username,settings.password,false,false,autoCommitAcknowledgements,false,0);sender.start();factory=opened;management=admin;requestor=requests;data=sender;}
        catch(Exception failure){if(requests!=null)try{requests.close();}catch(Exception ignored){}if(admin!=null)try{admin.close();}catch(Exception ignored){}if(sender!=null)try{sender.close();}catch(Exception ignored){}if(opened!=null)opened.close();locator.close();throw classify(failure);}
        } finally {
            if (store != null) {
                try { java.nio.file.Files.deleteIfExists(store); }
                catch (java.io.IOException retained) { store.toFile().deleteOnExit(); }
            }
        }
    }
    private static Failure reject(String code){return new Failure(code,false,null);}
    private Object reply(ClientMessage message)throws Exception{ClientMessage response=requestor.request(message,settings.requestTimeoutMillis);if(response==null)throw new Failure("ARTEMIS_MANAGEMENT_TIMEOUT",true,null);if(!ManagementHelper.hasOperationSucceeded(response))throw reject("ARTEMIS_MANAGEMENT_REJECTED");return ManagementHelper.getResult(response);}
    Object attribute(String resource,String name)throws Exception{ClientMessage message=management.createMessage(false);ManagementHelper.putAttribute(message,resource,name);return reply(message);}
    Object operation(String resource,String name,Object... arguments)throws Exception{ClientMessage message=management.createMessage(false);ManagementHelper.putOperationInvocation(message,resource,name,arguments);return reply(message);}
    private static JsonObject object(String value){try(JsonReader reader=Json.createReader(new StringReader(value))){return reader.readObject();}}
    private String capabilities(String address)throws Exception{
        if(!Boolean.TRUE.equals(attribute("broker","active")))throw new Failure("ARTEMIS_BROKER_ACTIVATING",true,null);if(!Boolean.TRUE.equals(attribute("broker","persistenceEnabled"))||!Boolean.TRUE.equals(attribute("broker","journalSyncTransactional"))||!Boolean.TRUE.equals(attribute("broker","journalSyncNonTransactional")))throw reject("ARTEMIS_SYNCHRONOUS_PERSISTENCE_REQUIRED");
        String name=String.valueOf(attribute("broker","name"));if(settings.brokerName!=null&&!settings.brokerName.isEmpty()&&!settings.brokerName.equals(name))throw reject("ARTEMIS_BROKER_BINDING_MISMATCH");String node=String.valueOf(attribute("broker","nodeID"));if(node.isEmpty()||node.equals("null"))throw reject("ARTEMIS_NODE_ID_REQUIRED");
        JsonObject policy=object(String.valueOf(operation("broker","getAddressSettingsAsJSON",address)));
        for(String key:Arrays.asList("autoCreateQueues","autoCreateAddresses","autoDeleteQueues","autoDeleteCreatedQueues","autoDeleteAddresses"))if(policy.getBoolean(key,true))throw reject("ARTEMIS_AUTOMATIC_RESOURCE_CHANGES_MUST_BE_DISABLED");
        boolean noExpiry=policy.getBoolean("noExpiry",false);if(!noExpiry)for(String key:Arrays.asList("expiryDelay","minExpiryDelay","maxExpiryDelay"))if(!policy.containsKey(key)||policy.getJsonNumber(key).longValue()!=-1)throw reject("ARTEMIS_EXPIRY_MUST_BE_DISABLED");
        checkOverflowPolicy(policy);
        if(!policy.containsKey("maxDeliveryAttempts")||policy.getInt("maxDeliveryAttempts")!=-1)throw reject("ARTEMIS_DELIVERY_DISCARD_MUST_BE_DISABLED");
        return node;
    }

    private static void checkOverflowPolicy(JsonObject policy) throws Exception {
        String full = policy.getString("addressFullMessagePolicy", policy.getString("addressFullPolicy", ""));
        String pageFull = policy.containsKey("pageFullMessagePolicy") && !policy.isNull("pageFullMessagePolicy")
                ? policy.getString("pageFullMessagePolicy") : "";
        if (!Set.of("PAGE", "BLOCK", "FAIL").contains(full) || "DROP".equals(pageFull))
            throw reject("ARTEMIS_DISCARD_POLICY_REJECTED");
    }
    public static void check(Settings settings)throws Exception{try(ArtemisTransport transport=new ArtemisTransport(settings,null)){try{transport.capabilities(settings.queuePrefix+"._capability_check");}catch(Exception failure){throw classify(failure);}}}
    public Set<String> directoryNames() throws Exception {
        if (settings.brokerName != null && !settings.brokerName.equals(attribute("broker","name")))
            throw reject("ARTEMIS_BROKER_BINDING_MISMATCH");
        Object raw = attribute("broker","queueNames");
        if (!(raw instanceof Object[]) || ((Object[])raw).length > 100000) throw reject("ARTEMIS_DIRECTORY_INVALID");
        Set<String> names = new TreeSet<>();
        for (Object name : (Object[])raw)
            if (name instanceof String && ((String)name).matches("[A-Za-z0-9][A-Za-z0-9._-]{0,254}")
                    && !((String)name).startsWith("activemq.")) names.add((String)name);
        return names;
    }

    public Map<String,String> directoryStats(String name) throws Exception {
        ClientSession.QueueQuery result = data.queueQuery(new SimpleString(name));
        if (!result.isExists() || result.isTemporary()) throw reject("ARTEMIS_DIRECTORY_INVALID");
        Map<String,String> fields = new LinkedHashMap<>();
        fields.put("address",result.getAddress().toString());
        fields.put("durable",Boolean.toString(result.isDurable()));
        fields.put("messages",Long.toString(result.getMessageCount()));
        fields.put("consumers",Integer.toString(result.getConsumerCount()));
        fields.put("routingType",String.valueOf(result.getRoutingType()));
        return fields;
    }

    private ClientSession.QueueQuery queue()throws Exception{return data.queueQuery(new SimpleString(queue));}
    private void shape(ClientSession.QueueQuery result)throws Exception{
        if(!result.isExists())throw reject("MESSAGE_DESTINATION_MISSING_REBUILD_REQUIRED");if(!result.isDurable()||result.isTemporary()||!Boolean.TRUE.equals(result.isNonDestructive())||result.isPurgeOnNoConsumers()||!Boolean.FALSE.equals(result.isLastValue())||!Boolean.FALSE.equals(result.isAutoDelete())||!Long.valueOf(-1).equals(result.getRingSize())||result.getFilterString()!=null||result.getRoutingType()!=RoutingType.ANYCAST||!queue.equals(result.getAddress().toString()))throw reject("ARTEMIS_QUEUE_CONFIGURATION_REQUIRES_PLAN");
        List<SimpleString> bindings=data.addressQuery(new SimpleString(queue)).getQueueNames();if(bindings.size()!=1||!bindings.contains(new SimpleString(queue)))throw reject("ARTEMIS_ADDRESS_BINDING_REQUIRES_PLAN");
        if (settings.multicastAddress != null && result.getConsumerCount() != 0)
            throw reject("ARTEMIS_RECEIPT_CONSUMER_FORBIDDEN");
    }
    /** Address identity is independent of the subscriber queues and their acknowledgement state. */
    private String resourceIdentity(String node) throws Exception {
        String receiptIdentity = "ARTEMIS_NODE_QUEUE_V1:" + node + ":" + attribute("queue." + queue, "ID");
        if (settings.multicastAddress == null) return receiptIdentity;
        String resource = "address." + settings.multicastAddress;
        String id = String.valueOf(attribute(resource, "Id"));
        if (!id.matches("[1-9][0-9]{0,18}")
                || !settings.multicastAddress.equals(attribute(resource, "address"))
                || !"[\"MULTICAST\"]".equals(attribute(resource, "routingTypesAsJSON")))
            throw reject("ARTEMIS_MULTICAST_ADDRESS_REQUIRES_PLAN");
        return receiptIdentity + ":MULTICAST:" + settings.multicastAddress + ":" + id;
    }

    private void requireBusinessQueue() throws Exception {
        if (settings.multicastAddress == null) return;
        var address = data.addressQuery(new SimpleString(settings.multicastAddress));
        if (!address.isExists()) throw reject("ARTEMIS_MULTICAST_ADDRESS_REQUIRES_PLAN");
        checkOverflowPolicy(object(String.valueOf(operation("broker", "getAddressSettingsAsJSON", settings.multicastAddress))));
        for (SimpleString name : address.getQueueNames()) {
            var business = data.queueQuery(name);
            if (business.isExists() && business.isDurable() && !business.isTemporary()
                    && business.getRoutingType() == RoutingType.MULTICAST && !business.isPurgeOnNoConsumers())
                return;
        }
        throw reject("ARTEMIS_MULTICAST_NO_BUSINESS_QUEUE");
    }

    private String manifest() {
        return settings.multicastAddress == null ? binding : binding + "\nMULTICAST\n" + settings.multicastAddress;
    }

    private void ownership()throws Exception{
        try(ClientConsumer browser=data.createConsumer(queue,true)){ClientMessage marker=browser.receive(settings.requestTimeoutMillis);if(marker==null)throw reject("ARTEMIS_PUBLICATION_MANIFEST_MISSING");byte[] body=new byte[marker.getBodyBuffer().readableBytes()];marker.getBodyBuffer().readBytes(body);if(!manifest().equals(marker.getStringProperty("rivomesh_publication_manifest"))||!Arrays.equals(body,manifest().getBytes(StandardCharsets.UTF_8)))throw reject("DESTINATION_ALREADY_OWNED");}
    }
    public void prepare(boolean allowCreate)throws Exception{
        if(verified)return;if(queue==null)throw new IllegalStateException("PUBLICATION_BINDING_REQUIRED");
        try{requireBusinessQueue();String node=capabilities(queue);ClientSession.QueueQuery result=queue();boolean created=!result.isExists();if(created){if(!allowCreate||confirmedHash!=null)throw reject("MESSAGE_DESTINATION_MISSING_REBUILD_REQUIRED");QueueConfiguration configuration=new QueueConfiguration(queue).setAddress(queue).setRoutingType(RoutingType.ANYCAST).setDurable(true).setTemporary(false).setNonDestructive(true).setAutoDelete(false).setPurgeOnNoConsumers(false).setRingSize(-1L).setAutoCreateAddress(true);try{operation("broker","createQueue",configuration.toJSON());}catch(Exception raced){if(!queue().isExists())throw raced;}result=queue();}shape(result);producer=data.createProducer(settings.multicastAddress == null ? queue : settings.multicastAddress);
            if(result.getMessageCount()==0){if(!allowCreate||confirmedHash!=null)throw reject("ARTEMIS_PUBLICATION_MANIFEST_MISSING");ClientMessage marker=data.createMessage(Message.BYTES_TYPE,true,0,System.currentTimeMillis(),(byte)4);marker.putStringProperty("rivomesh_publication_manifest",manifest());marker.getBodyBuffer().writeBytes(manifest().getBytes(StandardCharsets.UTF_8));producer.send(queue,marker);data.commit();}
            ownership();verifyProgress();identity=resourceIdentity(node);verified=true;
        }catch(Exception failure){throw classify(failure);}
    }
    /** Browse the saved message and verify that the queue retained its physical identity. */
    public String verifyPrecedingCommit(String progress,String expectedEventId)throws Exception {
        resumeProgress(progress);
        if(!expectedEventId.equals(confirmedEventId))throw reject("ARTEMIS_RECOVERY_PUBLICATION_UNCERTAIN");
        try {
            String node=capabilities(queue);
            shape(queue());
            String physical=resourceIdentity(node);
            ownership();
            verifyProgress();
            shape(queue());
            if(!physical.equals(resourceIdentity(String.valueOf(attribute("broker","nodeID")))))
                throw reject("ARTEMIS_RESOURCE_ID_CHANGED");
            return physical;
        } catch(Exception failure) {
            throw classify(failure);
        }
    }

    public String identity(){return verified?identity:null;}

    /** Receives one CORE message at a time. ACK and commit remain explicit operations. */
    public static final class Ingress implements AutoCloseable {
        private final ArtemisTransport transport;
        private final String queue;
        private ClientConsumer consumer;

        public Ingress(Settings settings, String queue) throws Exception {
            this.queue = queue;
            transport = new ArtemisTransport(settings, null, false);
        }

        public synchronized String identity() throws Exception {
            try {
                String node = transport.capabilities(queue);
                var result = transport.data.queueQuery(new SimpleString(queue));
                if (!result.isExists()) throw reject("ARTEMIS_SOURCE_QUEUE_ABSENT");
                if (!result.isDurable() || result.isTemporary() || !Boolean.TRUE.equals(result.isExclusive())
                        || !Boolean.FALSE.equals(result.isNonDestructive()) || result.getMaxConsumers() != 1
                        || result.isPurgeOnNoConsumers() || !Boolean.FALSE.equals(result.isAutoDelete())
                        || !Boolean.FALSE.equals(result.isLastValue()) || !Long.valueOf(-1).equals(result.getRingSize())
                        || result.getFilterString() != null || result.getRoutingType() != RoutingType.ANYCAST
                        || !queue.equals(result.getAddress().toString())) throw reject("ARTEMIS_SOURCE_QUEUE_PROFILE_INVALID");
                Object value = transport.attribute("queue." + queue, "ID");
                String nativeId = String.valueOf(value);
                if (!node.matches("[A-Za-z0-9_.-]{1,128}") || !nativeId.matches("[1-9][0-9]{0,18}"))
                    throw reject("ARTEMIS_SOURCE_NATIVE_QUEUE_ID_INVALID");
                return node + ":" + nativeId;
            } catch (Exception failure) { throw classify(failure); }
        }

        public synchronized void subscribe(String expectedIdentity) throws Exception {
            try {
                if (!expectedIdentity.equals(identity())) throw reject("ARTEMIS_SOURCE_QUEUE_CHANGED");
                if (consumer != null) throw new IllegalStateException("ARTEMIS_SOURCE_CONSUMER_ALREADY_OPEN");
                consumer = transport.data.createConsumer(queue);
            } catch (Exception failure) { throw classify(failure); }
        }

        public synchronized Received receive() throws Exception {
            try {
                if (consumer == null) throw new IllegalStateException("ARTEMIS_SOURCE_CONSUMER_REQUIRED");
                ClientMessage message = consumer.receive(250);
                if (message == null) return null;
                if (!message.isDurable() || message.getType() != Message.BYTES_TYPE || message.getMessageID() <= 0
                        || message.getExpiration() != 0 || message.getPriority() != 4
                        || message.containsProperty(Message.HDR_SCHEDULED_DELIVERY_TIME))
                    throw reject("ARTEMIS_SOURCE_MESSAGE_PROFILE_INVALID");
                int size = message.getBodyBuffer().readableBytes();
                if (size > transport.settings.maxMessageBytes) throw reject("ARTEMIS_SOURCE_MESSAGE_TOO_LARGE");
                byte[] body = new byte[size];
                message.getBodyBuffer().readBytes(body);
                return new Received(message, body);
            } catch (Exception failure) { throw classify(failure); }
        }

        public synchronized void acknowledge(Received received) throws Exception {
            try {
                received.message.acknowledge();
                transport.data.commit();
            } catch (Exception failure) { throw classify(failure); }
        }

        @Override public synchronized void close() {
            if (consumer != null) try { consumer.close(); } catch (Exception ignored) { /* Closing session releases credit. */ }
            transport.close();
        }
    }

    public static final class Received {
        private final ClientMessage message;
        private final byte[] body;

        private Received(ClientMessage message, byte[] body) { this.message = message; this.body = body; }
        public long nativeId() { return message.getMessageID(); }
        public byte[] body() { return body.clone(); }
    }

    public void publish(List<Publication> messages) throws Exception {
        if (!verified || producer == null) throw new IllegalStateException("PUBLICATION_NOT_PREPARED");
        try {
            String node = capabilities(queue);
            shape(queue());
            if (!identity.equals(resourceIdentity(node))) throw reject("ARTEMIS_RESOURCE_ID_CHANGED");
            ownership();
            verifyProgress();
            requireBusinessQueue();

            long unrouted = unroutedCount();
            String digest = null;
            for (Publication publication : messages) {
                if (publication.body == null || publication.body.length > settings.maxMessageBytes) throw reject("MESSAGE_TOO_LARGE");
                if (publication.id == null || publication.id.isEmpty() || publication.id.length() > 512)
                    throw reject("ARTEMIS_EVENT_ID_INVALID");
                digest = contentHash(publication.id, publication.body);
                ClientMessage message = data.createMessage(Message.BYTES_TYPE, true, 0, System.currentTimeMillis(), (byte) 4);
                for (Map.Entry<String, String> header : publication.headers.entrySet())
                    message.putStringProperty(header.getKey(), header.getValue());
                writeRecord(message, publication.id, digest, publication.body);
                message.putStringProperty("rivomesh_channel", publication.channel);
                if (publication.key != null) message.putStringProperty("rivomesh_key", publication.key);
                producer.send(message);
            }
            if (settings.multicastAddress != null && !messages.isEmpty()) {
                Publication last = messages.get(messages.size() - 1);
                // The private queue retains only the confirmation digest, within the same Core transaction.
                ClientMessage receipt = data.createMessage(Message.BYTES_TYPE, true, 0, System.currentTimeMillis(), (byte) 4);
                writeRecord(receipt, last.id, digest, digest.getBytes(StandardCharsets.UTF_8));
                producer.send(queue, receipt);
            }
            data.commit();

            shape(queue());
            if (!identity.equals(resourceIdentity(String.valueOf(attribute("broker", "nodeID")))))
                throw reject("ARTEMIS_RESOURCE_ID_CHANGED");
            if (unrouted != unroutedCount()) throw reject("ARTEMIS_MULTICAST_NO_BUSINESS_QUEUE");
            ownership();
            if (!messages.isEmpty()) {
                Publication last = messages.get(messages.size() - 1);
                confirmedMessageId = record(last.id, digest, -1);
                confirmedEventId = last.id;
                confirmedHash = digest;
            }
        } catch (Exception failure) {
            try { data.rollback(); } catch (Exception ignored) {}
            throw classify(failure);
        }
    }

    private long unroutedCount() throws Exception {
        if (settings.multicastAddress == null) return 0;
        Object count = attribute("address." + settings.multicastAddress, "unRoutedMessageCount");
        if (!(count instanceof Number)) throw reject("ARTEMIS_MULTICAST_ADDRESS_REQUIRES_PLAN");
        return ((Number) count).longValue();
    }

    private static void writeRecord(ClientMessage message, String event, String digest, byte[] body) {
        message.putStringProperty("rivomesh_event_id", event);
        message.putStringProperty("rivomesh_publication_digest", digest);
        message.getBodyBuffer().writeBytes(body);
    }

    private static Exception classify(Exception failure){if(failure instanceof Failure)return failure;if(failure instanceof ActiveMQException){String type=((ActiveMQException)failure).getType().name();boolean retry=Arrays.asList("CONNECTION_TIMEDOUT","NOT_CONNECTED","DISCONNECTED","OBJECT_CLOSED","UNBLOCKED","CONNECTION_DESTROYED","IO_ERROR","PACKET_RESPONSE_TIMEOUT","ADDRESS_FULL","SESSION_CREATION_REJECTED").contains(type);return new Failure("ARTEMIS_"+type,retry,failure);}return failure;}
    @Override public void close(){if(producer!=null)try{producer.close();}catch(Exception ignored){}try{data.close();}catch(Exception ignored){}try{requestor.close();}catch(Exception ignored){}try{management.close();}catch(Exception ignored){}factory.close();locator.close();}
}
