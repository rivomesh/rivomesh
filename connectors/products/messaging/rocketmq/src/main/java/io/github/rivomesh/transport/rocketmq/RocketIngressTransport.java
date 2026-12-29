package io.github.rivomesh.transport.rocketmq;

import org.apache.rocketmq.acl.common.AclClientRPCHook;
import org.apache.rocketmq.acl.common.SessionCredentials;
import org.apache.rocketmq.client.consumer.DefaultMQPullConsumer;
import org.apache.rocketmq.client.consumer.PullStatus;
import org.apache.rocketmq.client.exception.MQBrokerException;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.impl.MQClientAPIImpl;
import org.apache.rocketmq.client.impl.MQClientManager;
import org.apache.rocketmq.common.message.MessageConst;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.common.message.MessageQueue;
import org.apache.rocketmq.remoting.exception.RemotingException;
import org.apache.rocketmq.remoting.protocol.ResponseCode;
import org.apache.rocketmq.remoting.protocol.header.QueryConsumerOffsetRequestHeader;
import org.apache.rocketmq.remoting.protocol.subscription.SubscriptionGroupConfig;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;

public final class RocketIngressTransport implements AutoCloseable {
    private static final long TIMEOUT = 4_000;
    private final DefaultMQPullConsumer consumer;
    private final MQClientAPIImpl api;
    private final MessageQueue queue;
    private final String cluster, broker, topic, group;
    private final boolean authenticated;
    private String primary;

    public record Queue(String broker, String topic, long first, long next) {}
    public record Record(long offset, long physicalOffset, String id, long bornTime, long storeTime, String keys,
                         String tags, byte[] body, Map<String, String> properties) {}

    public RocketIngressTransport(String nameservers, String cluster, String broker, String topic, String group) throws Exception {
        this(nameservers, cluster, broker, topic, group, null, null);
    }

    public RocketIngressTransport(String nameservers, String cluster, String broker, String topic, String group,
                                  String accessKey, String secretKey) throws Exception {
        this.cluster = cluster;
        this.broker = broker;
        this.topic = topic;
        this.group = group;
        queue = topic == null ? null : new MessageQueue(topic, broker, 0);
        authenticated = accessKey != null && !accessKey.isEmpty();
        var hook = authenticated ? new AclClientRPCHook(new SessionCredentials(accessKey, secretKey)) : null;
        consumer = new DefaultMQPullConsumer(group, hook);
        consumer.setInstanceName(UUID.randomUUID().toString());
        consumer.setNamesrvAddr(nameservers);
        consumer.setVipChannelEnabled(false);
        consumer.setUseTLS(false);
        consumer.setClientCallbackExecutorThreads(1);
        consumer.setMqClientApiTimeout((int) TIMEOUT);
        var manager = MQClientManager.getInstance();
        var factory = manager.getOrCreateMQClientInstance(consumer, hook);
        factory.getNettyClientConfig().setConnectTimeoutMillis(3_000);
        factory.getNettyClientConfig().setClientWorkerThreads(1);
        factory.getNettyClientConfig().setClientCallbackExecutorThreads(1);
        try {
            consumer.start();
            api = factory.getMQClientAPIImpl();
        } catch (Exception failure) {
            consumer.shutdown();
            factory.shutdown();
            manager.removeClientFactory(factory.getClientId());
            throw classify(failure);
        }
    }

    // NameServer RPC only. Never start a producer, pull consumer or offset store.
    public static java.util.Map<String,java.util.Map<String,String>> directory(String servers,String cluster,
            String broker,String user,String password,String topic) throws Exception {
        var config = new org.apache.rocketmq.remoting.netty.NettyClientConfig();
        config.setConnectTimeoutMillis(3000);
        config.setClientWorkerThreads(1);
        config.setClientCallbackExecutorThreads(1);
        config.setUseTLS(false);
        var hook = user == null || user.isEmpty() ? null : new AclClientRPCHook(new SessionCredentials(user,password));
        var client = new MQClientAPIImpl(config,new org.apache.rocketmq.client.impl.ClientRemotingProcessor(null),
                hook,new org.apache.rocketmq.client.ClientConfig());
        try {
            client.updateNameServerAddressList(servers);
            client.start();
            var info = client.getBrokerClusterInfo(TIMEOUT);
            if (!Set.of(broker).equals(info.getClusterAddrTable().get(cluster)))
                throw rejected("ROCKETMQ_SOURCE_STANDALONE_BROKER_REQUIRED");
            var topics = client.getTopicsByCluster(cluster,TIMEOUT).getTopicList();
            if (topics.size()>100000) throw rejected("ROCKETMQ_DIRECTORY_INVALID");
            var rows = new java.util.TreeMap<String,java.util.Map<String,String>>();
            if (topic.isEmpty()) {
                for (var name : topics) if (name.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,126}"))
                    rows.put(name,java.util.Map.of());
            } else {
                if (!topics.contains(topic)) throw rejected("ROCKETMQ_DIRECTORY_INVALID");
                var route = client.getTopicRouteInfoFromNameServer(topic,TIMEOUT);
                for (var q : route.getQueueDatas()) if (broker.equals(q.getBrokerName()))
                    rows.put(topic,java.util.Map.of("brokerName",broker,"clusterName",cluster,
                            "readQueues",String.valueOf(q.getReadQueueNums()),"writeQueues",String.valueOf(q.getWriteQueueNums())));
                if (rows.isEmpty()) throw rejected("ROCKETMQ_DIRECTORY_INVALID");
            }
            return rows;
        } finally { client.shutdown(); }
    }

    private String nativeBroker() throws Exception {
        var metadata = api.getBrokerClusterInfo(TIMEOUT);
        var selected = metadata.getBrokerAddrTable().get(broker);
        if (selected == null || !selected.getBrokerAddrs().containsKey(0L))
            throw new RocketTransport.Failure("ROCKETMQ_SOURCE_PRIMARY_UNAVAILABLE", true, null);
        if (!cluster.equals(selected.getCluster()) || !Set.of(broker).equals(metadata.getClusterAddrTable().get(cluster))
                || selected.getBrokerAddrs().size() != 1)
            throw rejected("ROCKETMQ_SOURCE_STANDALONE_BROKER_REQUIRED");

        String master = selected.getBrokerAddrs().get(0L);
        var configured = api.getBrokerConfig(master, TIMEOUT);
        if (!broker.equals(configured.getProperty("brokerName")) || !cluster.equals(configured.getProperty("brokerClusterName"))
                || !"0".equals(configured.getProperty("brokerId"))
                || !"SYNC_FLUSH".equals(configured.getProperty("flushDiskType"))
                || !"false".equals(configured.getProperty("enableControllerMode"))
                || !"false".equals(configured.getProperty("enableDLegerCommitLog"))
                || !"false".equals(configured.getProperty("autoCreateTopicEnable"))
                || !"false".equals(configured.getProperty("cleanFileForciblyEnable")))
            throw rejected("ROCKETMQ_SOURCE_PERSISTENT_BROKER_PROFILE_REQUIRED");
        if (authenticated && (!"true".equals(configured.getProperty("authenticationEnabled"))
                || !"true".equals(configured.getProperty("authorizationEnabled"))))
            throw rejected("ROCKETMQ_SOURCE_ACL2_REQUIRED");
        return master;
    }

    public void checkBroker() throws Exception {
        try {
            nativeBroker();
        } catch (Exception error) {
            throw classify(error);
        }
    }

    /** Reads the NameServer inventory without assigning a topic or a consumer group. */
    public static void checkNameserver(String nameserver) throws Exception {
        try (var ingress = new RocketIngressTransport(nameserver, null, null, null, "rivomesh_connection_probe")) {
            var brokers = ingress.api.getBrokerClusterInfo(TIMEOUT).getBrokerAddrTable();
            if (brokers == null || brokers.isEmpty())
                throw new RocketTransport.Failure("ROCKETMQ_BROKER_UNAVAILABLE", true, null);
        } catch (Exception failure) {
            throw classify(failure);
        }
    }

    private String route() throws Exception {
        String master = nativeBroker();
        var topicRoute = api.getTopicRouteInfoFromNameServer(topic, TIMEOUT);
        if (topicRoute == null || topicRoute.getQueueDatas().size() != 1 || topicRoute.getBrokerDatas().size() != 1
                || !broker.equals(topicRoute.getQueueDatas().getFirst().getBrokerName())
                || topicRoute.getQueueDatas().getFirst().getReadQueueNums() != 1
                || topicRoute.getQueueDatas().getFirst().getWriteQueueNums() != 1
                || !broker.equals(topicRoute.getBrokerDatas().getFirst().getBrokerName())
                || !master.equals(topicRoute.getBrokerDatas().getFirst().getBrokerAddrs().get(0L))
                || topicRoute.getTopicQueueMappingByBroker() != null && !topicRoute.getTopicQueueMappingByBroker().isEmpty())
            throw rejected("ROCKETMQ_SOURCE_SINGLE_QUEUE_REQUIRED");
        primary = master;
        return master;
    }

    public Queue queue() throws Exception {
        try {
            route();
            long first = consumer.minOffset(queue), next = consumer.maxOffset(queue);
            if (first < 0 || next < first) throw rejected("ROCKETMQ_SOURCE_OFFSET_RANGE_INVALID");
            return new Queue(broker, topic, first, next);
        } catch (Exception error) {
            throw classify(error);
        }
    }

    public long confirmed() throws Exception {
        try {
            var query = new QueryConsumerOffsetRequestHeader();
            query.setTopic(topic);
            query.setConsumerGroup(group);
            query.setQueueId(0);
            query.setSetZeroIfNotFound(false);
            return api.queryConsumerOffset(primary == null ? route() : primary, query, TIMEOUT);
        } catch (MQBrokerException rejected) {
            if (rejected.getResponseCode() == ResponseCode.QUERY_NOT_FOUND) return -1;
            throw classify(rejected);
        } catch (Exception error) {
            throw classify(error);
        }
    }

    public void prepareGroup() throws Exception {
        try {
            var config = new SubscriptionGroupConfig();
            config.setGroupName(group);
            api.createSubscriptionGroup(route(), config, TIMEOUT);
        } catch (Exception error) {
            throw classify(error);
        }
    }

    public void confirm(long offset) throws Exception {
        try {
            consumer.getDefaultMQPullConsumerImpl().updateConsumeOffsetToBroker(queue, offset, false);
            if (confirmed() != offset)
                throw new RocketTransport.Failure("ROCKETMQ_SOURCE_OFFSET_CONFIRMATION_UNAVAILABLE", true, null);
        } catch (Exception error) {
            throw classify(error);
        }
    }

    public Record retained(long offset) throws Exception {
        var records = pull(offset, 1);
        if (records.size() != 1) throw rejected("ROCKETMQ_SOURCE_ANCHOR_UNAVAILABLE");
        return records.getFirst();
    }

    public List<Record> pull(long offset, int max) throws Exception {
        try {
            var response = consumer.pull(queue, "*", offset, max, TIMEOUT);
            if (response.getPullStatus() == PullStatus.NO_NEW_MSG && response.getNextBeginOffset() == offset)
                return List.of();
            if (response.getPullStatus() != PullStatus.FOUND || response.getMsgFoundList() == null
                    || response.getMsgFoundList().isEmpty() || response.getMsgFoundList().size() > max)
                throw rejected("ROCKETMQ_SOURCE_OFFSET_GAP");
            var received = response.getMsgFoundList().stream().map(this::copy).toList();
            long expected = offset;
            for (Record record : received) {
                if (record.offset() != expected++) throw rejected("ROCKETMQ_SOURCE_OFFSET_GAP");
            }
            if (response.getNextBeginOffset() != expected) throw rejected("ROCKETMQ_SOURCE_OFFSET_GAP");
            return received;
        } catch (Exception error) {
            throw classify(error);
        }
    }

    private Record copy(MessageExt message) {
        if (!topic.equals(message.getTopic()) || message.getQueueId() != 0 || message.getQueueOffset() < 0
                || message.getCommitLogOffset() < 0 || message.getMsgId() == null || message.getBody() == null)
            throw rejected("ROCKETMQ_SOURCE_RECORD_IDENTITY_CHANGED");
        var properties = new TreeMap<>(message.getProperties());
        properties.remove(MessageConst.PROPERTY_MIN_OFFSET);
        properties.remove(MessageConst.PROPERTY_MAX_OFFSET);
        return new Record(message.getQueueOffset(), message.getCommitLogOffset(), message.getMsgId(),
                message.getBornTimestamp(), message.getStoreTimestamp(), message.getKeys(), message.getTags(),
                message.getBody(), Map.copyOf(properties));
    }

    private static IllegalStateException rejected(String code) { return new IllegalStateException(code); }

    private static Exception classify(Exception error) {
        if (error instanceof RocketTransport.Failure) return error;
        if (error instanceof RemotingException)
            return new RocketTransport.Failure("ROCKETMQ_SOURCE_CONNECTION_UNAVAILABLE", true, error);
        if (error instanceof MQBrokerException rejected) {
            int code = rejected.getResponseCode();
            if (code == ResponseCode.NO_PERMISSION) return accessRejected(error);
            boolean retry = code == ResponseCode.SYSTEM_ERROR || code == ResponseCode.SYSTEM_BUSY
                    || code == ResponseCode.SERVICE_NOT_AVAILABLE;
            return new RocketTransport.Failure("ROCKETMQ_SOURCE_BROKER_" + code, retry, error);
        }
        if (error instanceof MQClientException rejected) {
            if (rejected.getResponseCode() == ResponseCode.NO_PERMISSION) return accessRejected(error);
            if (rejected.getCause() instanceof RemotingException)
                return new RocketTransport.Failure("ROCKETMQ_SOURCE_CONNECTION_UNAVAILABLE", true, error);
            return new RocketTransport.Failure("ROCKETMQ_SOURCE_ROUTE_OR_GROUP_REJECTED", false, error);
        }
        return error;
    }

    private static RocketTransport.Failure accessRejected(Exception error) {
        return new RocketTransport.Failure("ROCKETMQ_SOURCE_ACCESS_REJECTED", false, error);
    }

    @Override public void close() { consumer.shutdown(); }
}
