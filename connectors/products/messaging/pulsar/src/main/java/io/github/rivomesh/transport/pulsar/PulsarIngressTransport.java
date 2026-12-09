package io.github.rivomesh.transport.pulsar;

import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionMode;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.common.policies.data.BacklogQuota;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

public final class PulsarIngressTransport implements AutoCloseable {
    public static final String TOPIC_INSTANCE = "rivomesh.ingress.instance";
    private static final String SUBSCRIPTION_GENERATION = "rivomesh.ingress.generation";
    private final PulsarTransport.Settings settings;
    private final PulsarAdmin admin;
    private final PulsarClient client;
    private final String subscription, generation;

    public record Id(long ledger, long entry) implements Comparable<Id> {
        public static final Id EARLIEST = new Id(-1, -1);

        public static Id parse(String text) {
            if (text != null && text.matches("(-1|0|[1-9][0-9]{0,18}):(-1|0|[1-9][0-9]{0,18})")) {
                int separator = text.indexOf(':');
                try {
                    return new Id(Long.parseLong(text.substring(0, separator)), Long.parseLong(text.substring(separator + 1)));
                } catch (NumberFormatException outsideRange) {
                    throw new IllegalArgumentException("PULSAR_SOURCE_MESSAGE_ID_INVALID");
                }
            }
            throw new IllegalArgumentException("PULSAR_SOURCE_MESSAGE_ID_INVALID");
        }

        @Override public String toString() { return ledger + ":" + entry; }

        @Override public int compareTo(Id other) {
            int ledgerOrder = Long.compare(ledger, other.ledger);
            return ledgerOrder == 0 ? Long.compare(entry, other.entry) : ledgerOrder;
        }
    }

    public record Entry(Id id, long publishTime, long eventTime, byte[] key, byte[] body, Map<String, String> properties) {}

    public PulsarIngressTransport(PulsarTransport.Settings settings, String subscription, String generation) throws Exception {
        PulsarTransport.validate(settings);
        this.settings = settings;
        this.subscription = subscription;
        this.generation = generation;
        admin = PulsarTransport.admin(settings.adminUrl, settings);
        try {
            client = PulsarTransport.client(settings);
        } catch (Exception failure) {
            admin.close();
            throw PulsarTransport.classify(failure);
        }
    }

    public static void probeBroker(PulsarTransport.Settings settings) throws Exception {
        try (var admin = PulsarTransport.admin(settings.adminUrl, settings)) {
            if (!admin.clusters().getClusters().contains(settings.cluster))
                throw rejected("PULSAR_SOURCE_CLUSTER_MISMATCH");
            if (admin.brokers().getActiveBrokers(settings.cluster).isEmpty())
                throw new PulsarTransport.Failure("PULSAR_BROKER_UNAVAILABLE", true, null);
        } catch (Exception failure) {
            throw PulsarTransport.classify(failure);
        }
    }

    public String checkTopic() throws Exception {
        try {
            String namespace = settings.topic.substring("persistent://".length(), settings.topic.lastIndexOf('/'));
            if (!List.of(settings.cluster).equals(admin.namespaces().getNamespaceReplicationClusters(namespace))
                    || admin.topics().getPartitionedTopicMetadata(settings.topic).partitions != 0)
                throw rejected("PULSAR_SOURCE_PERSISTENT_SINGLE_TOPIC_REQUIRED");
            String identity = topicIdentity();
            var policies = admin.topicPolicies();
            var retention = policies.getRetention(settings.topic, true);
            var ttl = policies.getMessageTTL(settings.topic, true);
            var inactive = policies.getInactiveTopicPolicies(settings.topic, true);
            var quotas = policies.getBacklogQuotaMap(settings.topic, true);
            if (retention == null || retention.getRetentionTimeInMinutes() != -1 || retention.getRetentionSizeInMB() != -1
                    || ttl == null || ttl != 0 || inactive == null || inactive.isDeleteWhileInactive()
                    || quotas != null && quotas.values().stream().anyMatch(q -> q.getPolicy() == BacklogQuota.RetentionPolicy.consumer_backlog_eviction))
                throw rejected("PULSAR_SOURCE_RETENTION_PROFILE_REQUIRED");
            return identity;
        } catch (Exception failure) {
            throw PulsarTransport.classify(failure);
        }
    }

    public String topicIdentity() throws Exception {
        try {
            String marker = admin.topics().getProperties(settings.topic).get(TOPIC_INSTANCE);
            if (marker == null || !marker.matches("[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}"))
                throw rejected("PULSAR_SOURCE_TOPIC_IDENTITY_REQUIRED");
            return marker;
        } catch (Exception failure) {
            throw PulsarTransport.classify(failure);
        }
    }

    public Id subscriptionCursor() throws Exception {
        try {
            var cursors = admin.topics().getInternalStats(settings.topic).cursors;
            var cursor = cursors.get(subscription);
            if (cursor == null) return null;
            var properties = admin.topics().getSubscriptionProperties(settings.topic, subscription);
            if (!generation.equals(properties.get(SUBSCRIPTION_GENERATION)))
                throw rejected("PULSAR_SOURCE_SUBSCRIPTION_IDENTITY_CHANGED");
            return Id.parse(cursor.markDeletePosition);
        } catch (Exception failure) {
            throw PulsarTransport.classify(failure);
        }
    }

    public Entry retained(Id id) throws Exception {
        try {
            var found = admin.topics().getMessageById(settings.topic, id.ledger(), id.entry());
            var entry = copy(found);
            if (!entry.id().equals(id)) throw rejected("PULSAR_SOURCE_RETAINED_ID_CHANGED");
            return entry;
        } catch (PulsarAdminException.NotFoundException expired) {
            throw rejected("PULSAR_SOURCE_RETAINED_MESSAGE_REQUIRED");
        } catch (Exception failure) {
            throw PulsarTransport.classify(failure);
        }
    }

    public Reader open(String identity, boolean create) throws Exception {
        try {
            if (!identity.equals(topicIdentity())) throw rejected("PULSAR_SOURCE_TOPIC_CHANGED");
            var cursor = subscriptionCursor();
            if (cursor == null) {
                if (!create) throw rejected("PULSAR_SOURCE_SUBSCRIPTION_MISSING");
                admin.topics().createSubscription(settings.topic, subscription, MessageId.earliest, false,
                        Map.of(SUBSCRIPTION_GENERATION, generation));
            }
            if (subscriptionCursor() == null) throw rejected("PULSAR_SOURCE_SUBSCRIPTION_MISSING");
            var consumer = client.newConsumer(Schema.BYTES).topic(settings.topic).subscriptionName(subscription)
                    .subscriptionType(SubscriptionType.Exclusive).subscriptionMode(SubscriptionMode.Durable)
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).receiverQueueSize(1)
                    .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS).isAckReceiptEnabled(true).subscribe();
            return new Reader(consumer);
        } catch (Exception failure) {
            throw PulsarTransport.classify(failure);
        }
    }

    private static Entry copy(Message<byte[]> message) {
        if (message == null || !(message.getMessageId() instanceof MessageIdAdv nativeId)
                || nativeId.getLedgerId() < 0 || nativeId.getEntryId() < 0
                || nativeId.getPartitionIndex() != -1 || nativeId.getBatchIndex() != -1
                || nativeId.getFirstChunkMessageId() != null || message.getData() == null)
            throw rejected("PULSAR_SOURCE_NON_BATCHED_MESSAGE_REQUIRED");
        return new Entry(new Id(nativeId.getLedgerId(), nativeId.getEntryId()), message.getPublishTime(),
                message.getEventTime(), message.hasKey() ? message.getKeyBytes() : null, message.getData(),
                Map.copyOf(message.getProperties()));
    }

    private static IllegalStateException rejected(String code) {
        return new IllegalStateException(code);
    }

    @Override public void close() throws Exception {
        try {
            client.close();
        } catch (Exception failure) {
            throw PulsarTransport.classify(failure);
        } finally {
            admin.close();
        }
    }

    public static final class Reader implements AutoCloseable {
        private final Consumer<byte[]> consumer;
        private Message<byte[]> pending;
        private Entry entry;

        private Reader(Consumer<byte[]> consumer) { this.consumer = consumer; }

        public Entry receive() throws Exception {
            if (pending != null) throw rejected("PULSAR_SOURCE_ACK_REQUIRED");
            try {
                pending = consumer.receive(500, TimeUnit.MILLISECONDS);
                entry = pending == null ? null : copy(pending);
                return entry;
            } catch (Exception failure) {
                throw PulsarTransport.classify(failure);
            }
        }

        public void acknowledge(Entry expected) throws Exception {
            if (pending == null || expected != entry) throw rejected("PULSAR_SOURCE_ACK_IDENTITY_MISMATCH");
            try {
                consumer.acknowledge(pending);
                pending.release();
                pending = null;
                entry = null;
            } catch (Exception failure) {
                throw PulsarTransport.classify(failure);
            }
        }

        @Override public void close() throws Exception {
            try {
                consumer.close();
            } catch (Exception failure) {
                throw PulsarTransport.classify(failure);
            } finally {
                if (pending != null) pending.release();
            }
        }
    }
}
