import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.MessageEvent;
import io.github.rivomesh.cdc.MessagePublishers;
import io.github.rivomesh.transport.rocketmq.RocketTransport;
import org.apache.rocketmq.client.consumer.DefaultMQPullConsumer;
import org.apache.rocketmq.client.consumer.PullStatus;
import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.common.message.MessageQueue;
import org.apache.rocketmq.client.producer.DefaultMQProducer;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/** Reads the original RocketMQ queue offsets and raw bytes without committing a consumer offset. */
public final class RocketFixtureReader {
    private static final String BROKER = "rivomesh-broker";

    public static void main(String[] arguments) throws Exception {
        if (arguments.length != 1 && arguments.length != 4)
            throw new IllegalArgumentException("Expected nameserver and optional pipeline, subscription and generation");

        var admin = new DefaultMQProducer("rivomesh_fixture_reader");
        admin.setInstanceName(UUID.randomUUID().toString());
        admin.setNamesrvAddr(arguments[0]);
        admin.setVipChannelEnabled(false);
        admin.start();
        try {
            var api = admin.getDefaultMQProducerImpl().getMqClientFactory().getMQClientAPIImpl();
            var broker = api.getBrokerClusterInfo(5000).getBrokerAddrTable().get(BROKER);
            if (broker == null || !"RivomeshTest".equals(broker.getCluster()))
                throw new IllegalStateException("Expected registered test broker");
            String route = broker.getBrokerAddrs().get(0L);
            if (route == null || !"SYNC_FLUSH".equals(api.getBrokerConfig(route, 5000).getProperty("flushDiskType")))
                throw new IllegalStateException("Expected the original synchronous master");
            if (arguments.length == 1) return;

            String binding = MessagePublishers.binding(arguments[1], arguments[2], arguments[3]);
            String topic = RocketTransport.physicalTopic("RM_CDC", binding);
            if (!api.getTopicListFromNameServer(5000).getTopicList().contains(topic)) return;
            var queue = new MessageQueue(topic, BROKER, 0);
            var consumer = new DefaultMQPullConsumer(MixAll.TOOLS_CONSUMER_GROUP);
            consumer.setInstanceName(UUID.randomUUID().toString());
            consumer.setNamesrvAddr(arguments[0]);
            consumer.setVipChannelEnabled(false);
            consumer.start();
            try {
                long end = consumer.maxOffset(queue);
                if (consumer.minOffset(queue) != 0 || end > 129)
                    throw new IllegalStateException("Expected bounded RocketMQ history from offset zero");
                if (end == 0) return;
                var records = new ArrayList<List<Object>>();
                long next = 0;
                while (next < end) {
                    var response = consumer.pull(queue, "*", next, (int) (end - next), 5000);
                    if (response.getPullStatus() != PullStatus.FOUND || response.getMsgFoundList().isEmpty())
                        throw new IllegalStateException("Retained RocketMQ range could not be read");
                    for (var message : response.getMsgFoundList()) {
                        long offset = next++;
                        if (offset >= end || offset != message.getQueueOffset() || message.getQueueId() != 0
                                || !topic.equals(message.getTopic()))
                            throw new IllegalStateException("Unexpected RocketMQ offset");
                        byte[] bytes = message.getBody();
                        if (offset == 0) {
                            if (!binding.equals(new String(bytes, StandardCharsets.UTF_8))
                                    || !binding.equals(message.getUserProperty("rivomesh_publication_manifest")))
                                throw new IllegalStateException("Expected the original ownership record");
                            continue;
                        }
                        String json = new String(bytes, StandardCharsets.UTF_8);
                        var event = Codec.decode(json, MessageEvent.class);
                        String channel = message.getUserProperty("rivomesh_channel");
                        if (event.version != 1 || event.id == null
                                || !event.id.equals(message.getUserProperty("rivomesh_event_id"))
                                || !arguments[1].equals(event.pipelineId) || !arguments[2].equals(event.subscriptionId)
                                || !arguments[3].equals(event.generation) || event.namespace == null
                                || channel == null || !channel.startsWith(event.namespace + "."))
                            throw new IllegalStateException("RocketMQ entry and envelope differ");
                        records.add(List.of(List.of(offset, message.getCommitLogOffset(), Codec.sha256(bytes)),
                                Codec.JSON.readTree(json)));
                    }
                }
                for (var record : records) System.out.println(Codec.encode(record));
            } finally {
                consumer.shutdown();
            }
        } finally {
            admin.shutdown();
        }
    }
}
