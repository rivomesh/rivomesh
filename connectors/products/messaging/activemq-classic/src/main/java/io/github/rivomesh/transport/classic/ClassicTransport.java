package io.github.rivomesh.transport.classic;

import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import javax.jms.*;
import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.command.ActiveMQQueue;

/** OpenWire local transactions. Management never consumes the retained owner/receipt records. */
public final class ClassicTransport implements AutoCloseable {
    public static final String EVENT_SELECTOR="rivomesh_record_type = 'EVENT'";
    public static final class Settings {
        public String ca,url,username,password,queuePrefix,virtualTopic;
        public int connectTimeoutMillis=5000,requestTimeoutMillis=10000,maxMessageBytes=1024*1024;
    }
    public static final class Broker {public String id,name,version;public boolean persistent,slave;}
    public interface Management {
        Broker broker()throws Exception;
        boolean exists(String queue)throws Exception;
        void create(String queue)throws Exception;
        long count(String queue)throws Exception;
        void consumers(String events,String receipts)throws Exception;
        void requireVirtualTopic(String topic)throws Exception;
        default void sourceConsumer(String queue, String selector, boolean subscribed) throws Exception {
            throw reject("CLASSIC_SOURCE_MANAGEMENT_UNAVAILABLE");
        }
        /** Null means this particular confirmed native message is absent. */
        String text(String queue,String jmsId)throws Exception;
    }
    public static final class Publication {public String id,channel,key;public byte[] body;public Map<String,String> headers=new TreeMap<>();}
    public static final class Failure extends Exception {
        public final String code;public final boolean retryable;
        public Failure(String code,boolean retryable,Throwable cause){super(code,cause);this.code=code;this.retryable=retryable;}
    }
    private final Settings settings;private final Management management;
    private final ActiveMQConnection connection;private final Session writes,browses;
    private final String binding,queue,receipts;
    private final List<String> ownedQueues;
    private MessageProducer producer;private String owner,receiptId,receiptHash;private boolean prepared;
    private static Failure reject(String code){return new Failure(code,false,null);}
    public static String physicalQueue(String prefix,String binding) {
        if(prefix==null||!prefix.matches("[A-Za-z][A-Za-z0-9_-]{0,47}")||binding==null||!binding.matches("rivomesh:[a-f0-9]{64}"))throw new IllegalArgumentException("CLASSIC_BINDING_INVALID");return prefix+"."+binding.substring(9);
    }
    public ClassicTransport(Settings s,Management management,String binding)throws Exception{
        this(s,management,binding,false);
    }
    private ClassicTransport(Settings s,Management management,String binding,boolean ingress)throws Exception{
        if(s==null||management==null||s.maxMessageBytes<1024)throw reject("CLASSIC_CONFIG_INVALID");
        settings = s;
        this.management = management;
        this.binding = binding;
        queue = binding == null ? null : physicalQueue(s.queuePrefix, binding);
        receipts = queue == null ? null : queue + (s.virtualTopic == null ? ".receipts" : ".virtual.receipts");
        ownedQueues = queue == null ? List.of() : s.virtualTopic == null ? List.of(queue, receipts) : List.of(receipts);
        ActiveMQConnectionFactory factory=connectionFactory(s,ingress);
        ActiveMQConnection opened=null;Session tx=null,read=null;
        try{opened=(ActiveMQConnection)factory.createConnection(s.username,s.password);opened.start();tx=opened.createSession(true,Session.SESSION_TRANSACTED);read=opened.createSession(false,Session.AUTO_ACKNOWLEDGE);connection=opened;writes=tx;browses=read;capabilities();}
        catch(Exception error){if(read!=null)try{read.close();}catch(Exception ignored){}if(tx!=null)try{tx.close();}catch(Exception ignored){}if(opened!=null)try{opened.close();}catch(Exception ignored){}throw classify(error);}
    }
    private static ActiveMQConnectionFactory connectionFactory(Settings s,boolean ingress)throws Exception{
        if(s.username==null||s.username.isEmpty()||s.password==null||s.connectTimeoutMillis<100||s.requestTimeoutMillis<100)throw reject("CLASSIC_CONFIG_INVALID");
        URI uri=new URI(s.url);if(!Arrays.asList("activemq","activemqs").contains(uri.getScheme())||uri.getHost()==null||uri.getUserInfo()!=null||uri.getQuery()!=null||uri.getFragment()!=null||uri.getPath()!=null&&!uri.getPath().isEmpty())throw reject("CLASSIC_ENDPOINT_INVALID");
        boolean tls=uri.getScheme().equals("activemqs");String host=uri.getHost();if(host.indexOf(':')>=0&&!host.startsWith("["))host="["+host+"]";
        String endpoint=(tls?"ssl":"tcp")+"://"+host+":"+(uri.getPort()<0?(tls?61617:61616):uri.getPort())+"?connectionTimeout="+s.connectTimeoutMillis+"&soTimeout="+s.requestTimeoutMillis+(tls?"&socket.verifyHostName=true":"");
        ActiveMQConnectionFactory factory;
        if (tls && s.ca != null) {
            var secured = new org.apache.activemq.ActiveMQSslConnectionFactory(endpoint);
            secured.setKeyAndTrustManagers(null, io.github.rivomesh.api.BrokerCa.managers(s.ca), null);
            factory = secured;
        } else factory = new ActiveMQConnectionFactory(endpoint);
        factory.setWatchTopicAdvisories(false);factory.setUseAsyncSend(false);factory.setAlwaysSyncSend(true);factory.setSendTimeout(s.requestTimeoutMillis);factory.setConnectResponseTimeout(s.connectTimeoutMillis);factory.setCloseTimeout(s.requestTimeoutMillis);factory.setTrustAllPackages(false);factory.setTrustedPackages(Collections.emptyList());factory.getPrefetchPolicy().setQueueBrowserPrefetch(1);
        if (ingress) {
            factory.getPrefetchPolicy().setQueuePrefetch(1);
            factory.getRedeliveryPolicy().setMaximumRedeliveries(-1);
        }
        return factory;
    }
    /** Authenticates an OpenWire session without opening a producer or declaring a queue. */
    public static void checkConnection(Settings settings) throws Exception {
        var factory = connectionFactory(settings, false);
        Connection connection = null;
        try {
            connection = factory.createConnection(settings.username, settings.password);
            connection.start();
        } catch (Exception failure) {
            throw classify(failure);
        } finally {
            if (connection != null) connection.close();
        }
    }
    private void capabilities()throws Exception{
        Broker broker=management.broker();if(!broker.persistent||broker.slave)throw reject("CLASSIC_DURABLE_MASTER_REQUIRED");
        if(connection.getBrokerInfo()==null||!Objects.equals(broker.id,connection.getBrokerInfo().getBrokerId().toString())||!Objects.equals(broker.name,connection.getBrokerInfo().getBrokerName()))throw reject("CLASSIC_ADMIN_WIRE_BROKER_MISMATCH");
    }
    /** Exclusive OpenWire consumption on one provisioned, monotonically sequenced queue. */
    public static final class Ingress implements AutoCloseable {
        public static final String MARKER_PROPERTY = "rivomesh_source_record";
        public static final String SEQUENCE_PROPERTY = "rivomesh_source_sequence";
        public static final String MARKER_PREFIX = "RIVOMESH_CLASSIC_SOURCE_V1:";
        private static final String MARKER_SELECTOR = MARKER_PROPERTY + " = 'OWNER'";
        private static final String SELECTOR = MARKER_PROPERTY + " IS NULL OR " + MARKER_PROPERTY + " <> 'OWNER'";

        private final ClassicTransport transport;
        private final String name;
        private MessageConsumer consumer;

        public Ingress(Settings settings, Management management, String name) throws Exception {
            this.name = name;
            transport = new ClassicTransport(settings, management, null, true);
        }

        public synchronized String identity() throws Exception {
            try {
                transport.capabilities();
                if (!transport.management.exists(name)) throw reject("CLASSIC_SOURCE_QUEUE_ABSENT");
                QueueBrowser browser = transport.browses.createBrowser(transport.browses.createQueue(name), MARKER_SELECTOR);
                try {
                    Enumeration<?> messages = browser.getEnumeration();
                    if (!messages.hasMoreElements()) throw reject("CLASSIC_SOURCE_MARKER_MISSING");
                    if (!(messages.nextElement() instanceof TextMessage marker) || messages.hasMoreElements()
                            || marker.getJMSDeliveryMode() != DeliveryMode.PERSISTENT || marker.getJMSExpiration() != 0
                            || marker.getText() == null || !marker.getText().matches(MARKER_PREFIX + "[a-f0-9]{32}")
                            || !validId(marker.getJMSMessageID())) throw reject("CLASSIC_SOURCE_MARKER_INVALID");
                    String witness = marker.getJMSMessageID() + "\n" + marker.getText();
                    return java.util.HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                            .digest(witness.getBytes(StandardCharsets.UTF_8)));
                } finally { browser.close(); }
            } catch (Exception failure) { throw classify(failure); }
        }

        public synchronized void subscribe(String expectedIdentity) throws Exception {
            try {
                if (!expectedIdentity.equals(identity())) throw reject("CLASSIC_SOURCE_QUEUE_CHANGED");
                if (consumer != null) throw reject("CLASSIC_SOURCE_CONSUMER_ALREADY_OPEN");
                transport.management.sourceConsumer(name, SELECTOR, false);
                consumer = transport.writes.createConsumer(new ActiveMQQueue(name + "?consumer.exclusive=true"), SELECTOR);
                transport.management.sourceConsumer(name, SELECTOR, true);
            } catch (Exception failure) { throw classify(failure); }
        }

        public synchronized void verifyConsumer() throws Exception {
            transport.management.sourceConsumer(name, SELECTOR, consumer != null);
        }

        public synchronized Received receive() throws Exception {
            try {
                if (consumer == null) throw reject("CLASSIC_SOURCE_CONSUMER_REQUIRED");
                Message incoming = consumer.receive(250);
                if (incoming == null) return null;
                if (!(incoming instanceof BytesMessage bytes) || bytes.getJMSDeliveryMode() != DeliveryMode.PERSISTENT
                        || bytes.getJMSExpiration() != 0 || bytes.getJMSPriority() != 4 || !validId(bytes.getJMSMessageID())
                        || !(bytes.getObjectProperty(SEQUENCE_PROPERTY) instanceof Long sequence) || sequence < 1
                        || bytes.getBodyLength() > transport.settings.maxMessageBytes)
                    throw reject("CLASSIC_SOURCE_MESSAGE_PROFILE_INVALID");
                byte[] body = new byte[(int) bytes.getBodyLength()];
                if (body.length > 0 && bytes.readBytes(body) != body.length) throw reject("CLASSIC_SOURCE_MESSAGE_BODY_INVALID");
                return new Received(sequence, bytes.getJMSMessageID(), body);
            } catch (Exception failure) { throw classify(failure); }
        }

        public synchronized void acknowledge() throws Exception {
            try { transport.writes.commit(); }
            catch (Exception failure) { throw classify(failure); }
        }

        private static boolean validId(String value) {
            return value != null && value.startsWith("ID:") && value.length() <= 512 && value.chars().noneMatch(Character::isISOControl);
        }

        @Override public synchronized void close() {
            if (consumer != null) try { consumer.close(); } catch (Exception ignored) { /* Session closure rolls back uncommitted delivery. */ }
            transport.close();
        }
    }

    public record Received(long sequence, String jmsId, byte[] body) {}
    public String identity(){return prepared?"CLASSIC_OWNER_V1:"+owner:null;}
    public void resumeProgress(String token)throws Exception{
        if(prepared||receiptId!=null)throw reject("CLASSIC_PROGRESS_ALREADY_ACTIVE");if(token==null)return;
        try{String[] fields=token.split(":",-1);if(fields.length!=4||!fields[0].equals("CLASSIC_RECEIPT_V1")||!fields[1].matches("[a-f0-9]{32}")||!fields[3].matches("[a-f0-9]{64}"))throw new IllegalArgumentException();String id=new String(Base64.getUrlDecoder().decode(fields[2]),StandardCharsets.UTF_8);if(!id.startsWith("ID:")||id.length()>1024||!Base64.getUrlEncoder().withoutPadding().encodeToString(id.getBytes(StandardCharsets.UTF_8)).equals(fields[2]))throw new IllegalArgumentException();owner=fields[1];receiptId=id;receiptHash=fields[3];}catch(Exception invalid){throw reject("CLASSIC_PROGRESS_INVALID");}
    }
    public String confirmedProgress(){return receiptId==null?null:"CLASSIC_RECEIPT_V1:"+owner+":"+Base64.getUrlEncoder().withoutPadding().encodeToString(receiptId.getBytes(StandardCharsets.UTF_8))+":"+receiptHash;}
    private String publicationName() { return settings.virtualTopic == null ? queue : settings.virtualTopic; }
    private String manifest(){return "RIVOMESH_CLASSIC_V1\n"+binding+"\n"+owner+"\n"+publicationName()+"\n"+receipts;}
    private TextMessage marker(String name)throws Exception{
        QueueBrowser browser=browses.createBrowser(browses.createQueue(name),"rivomesh_record_type = 'OWNER'");try{
            Enumeration<?> messages=browser.getEnumeration();if(!messages.hasMoreElements())return null;Object first=messages.nextElement();if(!(first instanceof TextMessage)||messages.hasMoreElements())throw reject("CLASSIC_PUBLICATION_MANIFEST_CHANGED");TextMessage found=(TextMessage)first;if(found.getJMSDeliveryMode()!=DeliveryMode.PERSISTENT||found.getJMSExpiration()!=0)throw reject("CLASSIC_PUBLICATION_MANIFEST_CHANGED");return found;
        }finally{browser.close();}
    }
    private void ownership() throws Exception {
        for (String name : ownedQueues) {
            if (!management.exists(name)) throw reject("MESSAGE_DESTINATION_MISSING_REBUILD_REQUIRED");
            TextMessage marker = marker(name);
            if (marker == null || !manifest().equals(marker.getText()))
                throw reject("CLASSIC_PUBLICATION_MANIFEST_MISSING_OR_CHANGED");
        }
        if (settings.virtualTopic != null) management.requireVirtualTopic(settings.virtualTopic);
        management.consumers(settings.virtualTopic == null ? queue : null, receipts);
    }
    private String nativeReceipt()throws Exception{
        String actual=management.text(receipts,receiptId);
        if(actual==null)throw reject("CLASSIC_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED");
        String prefix="RIVOMESH_RECEIPT_V2:"+receiptHash+":";
        if(!("RIVOMESH_RECEIPT_V1:"+receiptHash).equals(actual)
                &&!(actual.startsWith(prefix)&&actual.substring(prefix.length()).matches("[a-f0-9]{64}")))
            throw reject("CLASSIC_CONFIRMED_HISTORY_CHANGED_REBUILD_REQUIRED");
        return actual;
    }
    private void verifyReceipt()throws Exception{
        if(receiptId!=null)nativeReceipt();
    }
    private static String boundReceipt(String hash,String eventId)throws Exception{
        byte[] event=MessageDigest.getInstance("SHA-256").digest(eventId.getBytes(StandardCharsets.UTF_8));
        return "RIVOMESH_RECEIPT_V2:"+hash+":"+java.util.HexFormat.of().formatHex(event);
    }
    /** The transactional receipt queue keeps the last event identity even after consumer ACK. */
    public String verifyPrecedingCommit(String token,String expectedEventId)throws Exception{
        resumeProgress(token);
        if(receiptId==null)throw reject("CLASSIC_RECOVERY_PUBLICATION_UNCERTAIN");
        try{
            capabilities();
            ownership();
            if(!boundReceipt(receiptHash,expectedEventId).equals(nativeReceipt()))
                throw reject("CLASSIC_RECOVERY_PUBLICATION_UNCERTAIN");
            ownership();
            capabilities();
            return "CLASSIC_OWNER_V1:"+owner;
        }catch(Exception failure){
            throw classify(failure);
        }
    }

    /** First use can establish new ownership or finish an interrupted ownership setup. */
    public void prepareOfflineStart() throws Exception {
        if (prepared || receiptId != null) throw reject("CLASSIC_PROGRESS_ALREADY_ACTIVE");
        try {
            capabilities();
            long first = -1;
            for (String name : ownedQueues) {
                long count = management.exists(name) ? management.count(name) : 0;
                if (count > 1 || first >= 0 && first != count)
                    throw reject("CLASSIC_OFFLINE_START_REQUIRES_EMPTY_QUEUES");
                first = count;
            }
            prepare(true);
            for (String name : ownedQueues)
                if (management.count(name) != 1) throw reject("CLASSIC_OFFLINE_START_REQUIRES_EMPTY_QUEUES");
        } catch (Exception failure) {
            throw classify(failure);
        }
    }

    public void prepare(boolean create) throws Exception {
        if (prepared) return;
        if (queue == null) throw reject("CLASSIC_BINDING_REQUIRED");
        try {
            capabilities();
            if (settings.virtualTopic != null) management.requireVirtualTopic(settings.virtualTopic);
            for (String name : ownedQueues) {
                if (management.exists(name)) continue;
                if (!create || receiptId != null) throw reject("MESSAGE_DESTINATION_MISSING_REBUILD_REQUIRED");
                management.create(name);
            }
            TextMessage retained = marker(receipts);
            producer = writes.createProducer(null);
            if (retained == null) {
                if (!create || receiptId != null) throw reject("CLASSIC_PUBLICATION_MANIFEST_MISSING_OR_CHANGED");
                for (String name : ownedQueues)
                    if (management.count(name) != 0) throw reject("CLASSIC_PUBLICATION_MANIFEST_MISSING_OR_CHANGED");
                owner = UUID.randomUUID().toString().replace("-", "");
                for (String name : ownedQueues) {
                    TextMessage message = writes.createTextMessage(manifest());
                    message.setStringProperty("rivomesh_record_type", "OWNER");
                    producer.send(writes.createQueue(name), message, DeliveryMode.PERSISTENT, 4, 0);
                }
                writes.commit();
            } else {
                String[] fields = retained.getText().split("\n", -1);
                if (fields.length != 5 || !fields[2].matches("[a-f0-9]{32}")) throw reject("DESTINATION_ALREADY_OWNED");
                if (owner != null && !owner.equals(fields[2])) throw reject("CLASSIC_RESOURCE_ID_CHANGED");
                owner = fields[2];
                if (!manifest().equals(retained.getText())) throw reject("DESTINATION_ALREADY_OWNED");
            }
            ownership();
            verifyReceipt();
            prepared = true;
        } catch (Exception error) {
            try { writes.rollback(); } catch (Exception ignored) {}
            throw classify(error);
        }
    }
    private static String digest(List<Publication> messages)throws Exception{
        MessageDigest hash=MessageDigest.getInstance("SHA-256");for(Publication message:messages)for(byte[] part:Arrays.asList(message.id.getBytes(StandardCharsets.UTF_8),message.channel.getBytes(StandardCharsets.UTF_8),(message.key==null?"":message.key).getBytes(StandardCharsets.UTF_8),message.body)){hash.update(ByteBuffer.allocate(4).putInt(part.length).array());hash.update(part);}StringBuilder out=new StringBuilder();for(byte b:hash.digest())out.append(String.format(Locale.ROOT,"%02x",b&255));return out.toString();
    }
    public void publish(List<Publication> messages)throws Exception{
        if(!prepared)throw reject("PUBLICATION_NOT_PREPARED");if(messages==null||messages.isEmpty())throw reject("CLASSIC_EMPTY_BATCH");
        for(Publication message:messages)if(message==null||message.id==null||message.id.isEmpty()||message.id.length()>512||message.channel==null||message.channel.length()>512||message.body==null||message.body.length>settings.maxMessageBytes)throw reject("CLASSIC_EVENT_INVALID");
        try{capabilities();ownership();verifyReceipt();String hash=digest(messages);
            Destination destination = settings.virtualTopic == null ? writes.createQueue(queue) : writes.createTopic(settings.virtualTopic);
            for(Publication publication:messages){BytesMessage message=writes.createBytesMessage();message.writeBytes(publication.body);for(Map.Entry<String,String> header:publication.headers.entrySet())message.setStringProperty(header.getKey(),header.getValue());message.setStringProperty("rivomesh_record_type","EVENT");message.setStringProperty("rivomesh_event_id",publication.id);message.setStringProperty("rivomesh_channel",publication.channel);if(publication.key!=null)message.setStringProperty("rivomesh_key",publication.key);producer.send(destination,message,DeliveryMode.PERSISTENT,4,0);}
            String bound=boundReceipt(hash,messages.get(messages.size()-1).id);
            TextMessage confirmation=writes.createTextMessage(bound);
            confirmation.setStringProperty("rivomesh_record_type","RECEIPT");
            producer.send(writes.createQueue(receipts),confirmation,DeliveryMode.PERSISTENT,4,0);
            writes.commit();
            String id=confirmation.getJMSMessageID();
            if(id==null||!id.startsWith("ID:")||!bound.equals(management.text(receipts,id)))throw reject("CLASSIC_RECEIPT_NOT_OBSERVED");
            ownership();
            receiptId=id;
            receiptHash=hash;
        }catch(Exception error){try{writes.rollback();}catch(Exception ignored){}throw classify(error);}
    }
    static Exception classify(Exception error){
        if(error instanceof Failure)return error;Deque<Throwable> pending=new ArrayDeque<>();Set<Throwable> seen=Collections.newSetFromMap(new IdentityHashMap<Throwable,Boolean>());pending.add(error);
        while(!pending.isEmpty()&&seen.size()<16){Throwable t=pending.removeFirst();if(!seen.add(t))continue;
            if(t instanceof javax.net.ssl.SSLException||t instanceof JMSSecurityException||t instanceof SecurityException)return new Failure(t instanceof javax.net.ssl.SSLException?"CLASSIC_TLS_REJECTED":"CLASSIC_AUTHORIZATION_REJECTED",false,error);
            if(t instanceof InvalidDestinationException||t instanceof InvalidSelectorException||t instanceof MessageFormatException||t instanceof MessageNotWriteableException)return new Failure("CLASSIC_EVENT_OR_DESTINATION_REJECTED",false,error);
            if(t.getCause()!=null)pending.add(t.getCause());if(t instanceof JMSException&&((JMSException)t).getLinkedException()!=null)pending.add(((JMSException)t).getLinkedException());
        }
        if(error instanceof JMSException)return new Failure(error instanceof ResourceAllocationException?"CLASSIC_CAPACITY_RETRY":"CLASSIC_CONNECTION_RETRY",true,error);return error;
    }
    @Override public void close(){if(producer!=null)try{producer.close();}catch(Exception ignored){}try{browses.close();}catch(Exception ignored){}try{writes.close();}catch(Exception ignored){}try{connection.close();}catch(Exception ignored){}}
}
