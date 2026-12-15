import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.Change;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.ConfirmedPublisher;
import io.github.rivomesh.cdc.JdbcJournal;
import io.github.rivomesh.cdc.JdbcPublicationStore;
import io.github.rivomesh.cdc.Journal;
import io.github.rivomesh.cdc.MessagePublishers;
import io.github.rivomesh.cdc.MessageSink;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.SourceTransaction;
import io.github.rivomesh.cdc.TableSchema;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.nio.file.Path;
import java.util.Arrays;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

class KafkaPartitionAcceptance {
    private static final String TOPIC = "fixture.events";
    private static final String PIPELINE = "kafka-multi";
    private static final String GENERATION = "kafka-multi-generation";
    private static final String OWNER = "b12fe711-1212-4ddd-ba03-cdcd0f2e8820";
    private static final TableSchema TABLE = table();

    public static void main(String[] args) throws Exception {
        var target = new PipelineConfig.Target();
        target.id = "kafka";
        target.setProductId("KAFKA");
        target.url = "kafka://" + args[0];
        target.mappings.put("sales", "orders");
        target.messaging = new PipelineConfig.Messaging();
        target.messaging.topic = TOPIC;
        target.messaging.autoCreate = false;
        target.messaging.setLegacyBrokerOption("kafkaPartitions", Codec.JSON.getNodeFactory().numberNode(2));
        if (args.length == 3 && "replicated-tls".equals(args[2])) {
            replicatedTls(target, args[0], Path.of(args[1]));
            return;
        }
        try (var admin = Admin.create(Map.of("bootstrap.servers", args[0]))) {
            create(admin);
            var config = new JdbcJournal.Settings();
            config.pipelineId = PIPELINE;
            config.driver = "org.h2.Driver";
            config.url = "jdbc:h2:file:" + Path.of(args[1], "journal") + ";WRITE_DELAY=0";
            try (var journal = new JdbcJournal(config)) {
                journal.initialize(Codec.sha256(PIPELINE), GENERATION, List.of(target.id));
                var first = journal.claim("partition-first", 120000);
                journal.saveSchema(first, TABLE);
                var snapshot = journal.beginSnapshot(first, "source", TABLE, position(0));
                journal.appendSnapshot(first, snapshot, 0, List.of(List.of(Cell.value("1"))));
                journal.finishSnapshot(first, snapshot);
                var left = transaction(1, 0);
                var right = transaction(2, 1);
                try (var sink = sink(journal, first, target)) {
                    sink.activate(first.epoch);
                    sink.prepare(first.epoch, TABLE);
                    sink.beginSnapshot(first.epoch, TABLE, snapshot);
                    sink.snapshotPart(first.epoch, TABLE, snapshot.snapshotId,
                            journal.snapshotParts("source", TABLE.id, snapshot.snapshotId, 0, 1).getFirst());
                    sink.finishSnapshot(first.epoch, TABLE, snapshot);
                    journal.append(first, left);
                    sink.apply(first.epoch, 1, left);
                    require(sink.checkpoint().sequence == 1, "First transaction did not advance");
                }
                journal.release(first);
                var restart = journal.claim("partition-restart", 120000);
                try (var sink = sink(journal, restart, target)) {
                    require(sink.activate(restart.epoch).sequence == 1, "Did not restore prior checkpoint");
                    sink.prepare(restart.epoch, TABLE);
                    journal.append(restart, right);
                    sink.apply(restart.epoch, 2, right);
                    require(sink.checkpoint().sequence == 2, "Second transaction did not advance");
                }

                var offsets = groups(args[0], left.id, right.id);
                var valid = new JdbcPublicationStore(journal, target.id, restart).progress();
                require(valid != null && valid.contains("KAFKA_PARTITION_CUT_V1"), "Missing persisted partition cut");
                verifyUncertainReplay(args[0], target, valid, right.id, offsets);
                var changed = transaction(3, 1);
                journal.append(restart, changed);
                // Partition 1 contains the second transaction. Removing its owned predecessor must block all sends.
                var partition = new TopicPartition(TOPIC, 1);
                admin.deleteRecords(Map.of(partition, RecordsToDelete.beforeOffset(offsets.get(partition)))).all().get();
                refuse(journal, restart, target, changed, valid, "KAFKA_PARTITION_RECEIPT_CHANGED");
                admin.createPartitions(Map.of(TOPIC, NewPartitions.increaseTo(3))).all().get();
                refuse(journal, restart, target, changed, valid, "KAFKA_TOPIC_CONFIGURATION_REQUIRES_PLAN");
                admin.deleteTopics(List.of(TOPIC)).all().get();
                create(admin);
                refuse(journal, restart, target, changed, valid, "KAFKA_PARTITION_RECEIPT_CHANGED");
            }
            verifyMaximumReceipt(admin, target, args[0]);
        }
        System.out.println("PASS MC-05 Kafka transaction and snapshot routing, independent groups, group work sharing and takeover, stable replay, persisted cut, missing predecessor, expansion and replacement refusal");
    }

    private static void replicatedTls(PipelineConfig.Target target, String endpoints, Path home) throws Exception {
        String ca = home.resolve("ca.pem").toString();
        String[] brokers = endpoints.split(",");
        target.url = "kafka://" + brokers[0];
        target.messaging.endpoints = List.of("kafka://" + brokers[1], "kafka://" + brokers[2]);
        target.messaging.securityProtocol = "SSL";
        target.messaging.tlsTrustCertsFilePath = "rivomesh://files/11111111-1111-4111-8111-111111111111@2";
        io.github.rivomesh.api.BrokerCa.install(Map.of(target.messaging.tlsTrustCertsFilePath, ca));
        target.messaging.replicas = 3;
        target.messaging.requestTimeoutMillis = 30000;
        var config = Map.<String,Object>of("bootstrap.servers", endpoints, "security.protocol", "SSL",
                "ssl.truststore.type", "PEM", "ssl.truststore.location", ca);
        String binding = MessagePublishers.binding(PIPELINE, target.id, GENERATION);
        try (var admin = Admin.create(config)) {
            var topic = new NewTopic(TOPIC, Map.of(0, List.of(1,2,3), 1, List.of(2,3,1)))
                    .configs(Map.of("cleanup.policy","delete","retention.ms","-1","retention.bytes","-1",
                            "min.insync.replicas","2","unclean.leader.election.enable","false","max.message.bytes","2097152"));
            admin.createTopics(List.of(topic)).all().get(60, TimeUnit.SECONDS);
            String cut = null;
            for (int stage = 0; stage < 3; stage++) {
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
                while (true) {
                    var layout = admin.describeTopics(List.of(TOPIC)).allTopicNames().get().get(TOPIC).partitions();
                    if (layout.stream().allMatch(p -> p.leader() != null && p.leader().id() > 0
                            && p.isr().size() >= 2) && (stage == 0 ? layout.get(0).leader().id() == 1
                            : layout.stream().noneMatch(p -> p.leader().id() == 1))) break;
                    require(System.nanoTime() < deadline, "Leader transfer timed out");
                    Thread.sleep(250);
                }
                try (var publisher = (ConfirmedPublisher.InitialProgress) MessagePublishers.open(target, binding)) {
                    publisher.resumeProgress(cut);
                    publisher.prepareInitialProgress();
                    if (cut != null) require(cut.equals(publisher.confirmedProgress()), "Changed TLS receipt");
                    if (stage == 2) break;
                    var event = new ConfirmedPublisher.Message();
                    event.id = "schema-" + stage;
                    event.destination = "orders.__schema";
                    event.key = TABLE.id;
                    event.headers.put("rivomesh_kind", "SCHEMA");
                    event.headers.put("rivomesh_event_id", event.id);
                    event.body = Codec.JSON.writeValueAsBytes(Map.of("id", event.id, "kind", "SCHEMA"));
                    publisher.publish(List.of(event));
                    require(!publisher.confirmedProgress().equals(cut), "TLS receipt did not advance");
                    cut = publisher.confirmedProgress();
                }
                if (stage == 0) java.nio.file.Files.createFile(home.resolve("kill-leader"));
            }
            System.out.println("PASS Kafka TLS replicated partition failover and receipt recovery");
        }
    }

    private static void refuse(JdbcJournal journal, Journal.Lease lease, PipelineConfig.Target target,
                               SourceTransaction pending, String progress, String code) throws Exception {
        try (var sink = sink(journal, lease, target)) {
            sink.activate(lease.epoch);
            try {
                sink.prepare(lease.epoch, TABLE);
                sink.apply(lease.epoch, 3, pending);
                throw new AssertionError("Unsafe Kafka resource accepted");
            } catch (SyncFailure failure) {
                require(code.equals(failure.code), "Expected " + code + ", got " + failure.code);
            }
            require(sink.checkpoint().sequence == 2
                    && progress.equals(new JdbcPublicationStore(journal, target.id, lease).progress()), "Invalid resource advanced progress");
        }
    }

    private static MessageSink sink(JdbcJournal journal, Journal.Lease lease, PipelineConfig.Target target) throws Exception {
        return new MessageSink(target.id, target.mappings, new JdbcPublicationStore(journal, target.id, lease),
                () -> MessagePublishers.open(target, MessagePublishers.binding(PIPELINE, target.id, GENERATION)),
                target.messaging.maxMessageBytes);
    }

    private static void create(Admin admin) throws Exception { create(admin, TOPIC, 2); }

    private static void create(Admin admin, String name, int partitions) throws Exception {
        var topic = new NewTopic(name, partitions, (short) 1).configs(Map.of("cleanup.policy", "delete", "retention.ms", "-1",
                "retention.bytes", "-1", "unclean.leader.election.enable", "false", "min.insync.replicas", "1",
                "max.message.bytes", "2097152"));
        var created = admin.createTopics(List.of(topic));
        var expectedId = created.topicId(name).get();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (System.nanoTime() < deadline) {
            try {
                var visible = admin.describeTopics(List.of(name)).topicNameValues().get(name).get(2, TimeUnit.SECONDS);
                if (expectedId.equals(visible.topicId()) && visible.partitions().size() == partitions
                        && visible.partitions().stream().allMatch(partition -> partition.leader() != null
                                && partition.leader().id() >= 0)) return;
            } catch (ExecutionException unavailable) {
                if (!(unavailable.getCause() instanceof UnknownTopicOrPartitionException)) throw unavailable;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("Kafka did not advertise the newly provisioned topic " + name);
    }

    private static void verifyMaximumReceipt(Admin admin, PipelineConfig.Target target, String endpoint) throws Exception {
        String topic = "fixture.maximum-partitions";
        create(admin, topic, 32);
        target.messaging.topic = topic;
        target.messaging.routeByKey = true;
        target.messaging.setLegacyBrokerOption("kafkaPartitions", Codec.JSON.getNodeFactory().numberNode(32));
        String binding = MessagePublishers.binding(PIPELINE, target.id, "maximum-partitions-generation");
        var schema = new ConfirmedPublisher.Message();
        schema.id = "wide-schema";
        schema.key = TABLE.id;
        schema.destination = "orders.__schema";
        schema.headers.put("rivomesh_kind", "SCHEMA");
        schema.headers.put("rivomesh_event_id", schema.id);
        schema.body = Codec.JSON.writeValueAsBytes(Map.of("id", schema.id, "kind", "SCHEMA"));
        String receipt;
        try (var publisher = (ConfirmedPublisher.InitialProgress) MessagePublishers.open(target, binding)) {
            publisher.prepareInitialProgress();
            var batch = new ArrayList<ConfirmedPublisher.Message>();
            batch.add(schema);
            for (String kind : List.of("BEGIN", "ROW", "ROW", "COMMIT")) {
                var item = new ConfirmedPublisher.Message();
                item.destination = "orders.items";
                item.id = "key-" + batch.size();
                item.key = "orders:42";
                item.headers.put("rivomesh_event_id", item.id);
                item.headers.put("rivomesh_kind", kind);
                item.body = Codec.JSON.writeValueAsBytes(Map.of("id", item.id, "kind", kind,
                        "transactionId", "tx-1", batch.size() == 3 ? "beforeKey" : "afterKey", item.key));
                batch.add(item);
            }
            publisher.publish(batch);
            receipt = publisher.confirmedProgress();
            require(receipt.length() <= 2048, "Maximum partition cut exceeds the journal limit");
        }
        try (var reopened = (ConfirmedPublisher.InitialProgress) MessagePublishers.open(target, binding)) {
            reopened.resumeProgress(receipt);
            reopened.prepareInitialProgress();
            require(receipt.equals(reopened.confirmedProgress()), "Maximum partition cut was not restored");
        }
        try (var consumer = reader(endpoint, "key-check")) {
            var lanes = new ArrayList<TopicPartition>();
            for (int i = 0; i < 32; i++) lanes.add(new TopicPartition(topic, i));
            int selected = (int)(Long.parseLong(Codec.sha256("orders:42").substring(0, 8), 16) % 32);
            var ends = consumer.endOffsets(lanes);
            for (var lane : lanes) {
                long expected = 3L + (lane.partition() == 0 ? 1 : 0) + (lane.partition() == selected ? 2 : 0);
                require(ends.get(lane) == expected, "Wrong key routing " + ends);
            }
            System.out.println("PASS MC-05 row and deletion on the same business-key partition");
        }
        System.out.println("PASS MC-05 32 partition confirmations fit the journal and reopen as one cut");
    }

    private static Map<TopicPartition, Long> groups(String endpoint, String left, String right) throws Exception {
        try (var first = reader(endpoint, "business-a"); var second = reader(endpoint, "business-a");
             var independent = reader(endpoint, "business-b")) {
            var a = new HashMap<String, ConsumerRecord<String, byte[]>>();
            var b = new HashMap<String, ConsumerRecord<String, byte[]>>();
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while ((first.assignment().size() != 1 || second.assignment().size() != 1
                    || independent.assignment().size() != 2) && System.nanoTime() < deadline) {
                first.poll(Duration.ofMillis(150));
                second.poll(Duration.ofMillis(150));
                independent.poll(Duration.ofMillis(150));
            }
            require(first.assignment().size() == 1 && second.assignment().size() == 1
                    && independent.assignment().size() == 2, "Business consumers did not settle their assignments");
            first.resume(first.assignment());
            second.resume(second.assignment());
            independent.resume(independent.assignment());
            while ((a.size() < 12 || b.size() < 12 || first.assignment().size() != 1 || second.assignment().size() != 1)
                    && System.nanoTime() < deadline) {
                collect(first, a);
                collect(second, a);
                collect(independent, b);
            }
            require(a.size() == 12 && a.keySet().equals(b.keySet()), "Businesses did not receive the same native records");
            require(first.assignment().size() == 1 && second.assignment().size() == 1
                    && Collections.disjoint(first.assignment(), second.assignment()), "Workers did not share Kafka partitions");
            first.commitSync();
            second.commitSync();
            independent.commitSync();
            var kinds = new HashMap<String, Set<String>>();
            var schemas = new HashSet<Integer>();
            var snapshots = new HashSet<Integer>();
            var next = new TreeMap<TopicPartition, Long>(Comparator.comparingInt(TopicPartition::partition));
            for (var record : a.values()) {
                var event = Codec.JSON.readTree(record.value());
                String kind = event.path("kind").asText();
                next.merge(new TopicPartition(record.topic(), record.partition()), record.offset() + 1, Math::max);
                if ("SCHEMA".equals(kind)) schemas.add(record.partition());
                if (kind.startsWith("SNAPSHOT_")) snapshots.add(record.partition());
                if (event.hasNonNull("transactionId")) {
                    String tx = event.path("transactionId").asText();
                    require(record.partition() == (tx.equals(left) ? 0 : 1) && (tx.equals(left) || tx.equals(right)),
                            "Transaction split across physical partitions");
                    kinds.computeIfAbsent(tx, ignored -> new HashSet<>()).add(kind);
                }
            }
            require(schemas.equals(Set.of(0, 1)) && snapshots.size() == 1, "Schema or snapshot routing differs");
            require(kinds.size() == 2 && kinds.values().stream().allMatch(k -> k.equals(Set.of("BEGIN", "ROW", "COMMIT"))),
                    "Missing transaction boundary");

            first.close(Duration.ofSeconds(5));
            deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            var afterTakeover = new HashMap<String, ConsumerRecord<String, byte[]>>();
            do { collect(second, afterTakeover); }
            while (second.assignment().size() != 2 && System.nanoTime() < deadline);
            require(second.assignment().size() == 2, "Surviving consumer did not take over both partitions");
            var committed = second.committed(second.assignment(), Duration.ofSeconds(5));
            require(next.entrySet().stream().allMatch(entry -> committed.get(entry.getKey()) != null
                    && committed.get(entry.getKey()).offset() == entry.getValue()), "Consumer offsets changed during takeover");
            second.resume(second.assignment());
            collect(second, afterTakeover);
            require(afterTakeover.isEmpty(), "Takeover redelivered acknowledged records");
            return next;
        }
    }

    private static void verifyUncertainReplay(String endpoint, PipelineConfig.Target target, String saved, String tx,
                                              Map<TopicPartition, Long> next) throws Exception {
        var event = new ConfirmedPublisher.Message();
        event.id = "fixture-uncertain-event";
        event.key = "stable-business-key";
        event.destination = "orders.items";
        event.headers.put("rivomesh_kind", "ROW");
        event.headers.put("rivomesh_event_id", event.id);
        event.body = Codec.JSON.writeValueAsBytes(Map.of("kind", "ROW", "id", event.id, "transactionId", tx));
        for (int attempt = 0; attempt < 2; attempt++) {
            try (var publisher = (ConfirmedPublisher.InitialProgress) MessagePublishers.open(target,
                    MessagePublishers.binding(PIPELINE, target.id, GENERATION))) {
                // Reopen the earlier journal cut both times, simulating a lost reply after native acceptance.
                publisher.resumeProgress(saved);
                publisher.prepareInitialProgress();
                publisher.publish(List.of(event));
                require(!saved.equals(publisher.confirmedProgress()), "No progress after replay");
            }
        }
        var partition = new TopicPartition(TOPIC, 1);
        try (var consumer = new KafkaConsumer<String, byte[]>(Map.of("bootstrap.servers", endpoint,
                "enable.auto.commit", false, "auto.offset.reset", "none"),
                new StringDeserializer(), new ByteArrayDeserializer())) {
            consumer.assign(Set.of(partition));
            long start = next.get(partition);
            consumer.seek(partition, start);
            int copies = 0;
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (copies < 2 && System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(200))) {
                    require(record.offset() == start + copies && event.key.equals(record.key())
                                    && Arrays.equals(event.body, record.value())
                                    && Arrays.equals(event.id.getBytes(java.nio.charset.StandardCharsets.UTF_8),
                                                     record.headers().lastHeader("rivomesh_event_id").value()),
                            "Uncertain replay changed message identity, position or bytes");
                    copies++;
                }
            }
            require(copies == 2, "Expected stable-ID redelivery after simulated lost confirmation");
        }
    }

    private static void collect(KafkaConsumer<String, byte[]> reader, Map<String, ConsumerRecord<String, byte[]>> records) {
        for (var record : reader.poll(Duration.ofMillis(150))) records.put(record.partition() + ":" + record.offset(), record);
    }

    private static KafkaConsumer<String, byte[]> reader(String endpoint, String group) {
        var consumer = new KafkaConsumer<String, byte[]>(Map.of("bootstrap.servers", endpoint, "group.id", group,
                "enable.auto.commit", false, "auto.offset.reset", "earliest", "session.timeout.ms", 10000),
                new StringDeserializer(), new ByteArrayDeserializer());
        consumer.subscribe(List.of(TOPIC), new ConsumerRebalanceListener() {
            @Override public void onPartitionsRevoked(Collection<TopicPartition> partitions) {}
            @Override public void onPartitionsAssigned(Collection<TopicPartition> partitions) { consumer.pause(partitions); }
        });
        return consumer;
    }

    private static TableSchema table() {
        var table = new TableSchema();
        table.id = TableSchema.identity("sales", "", "items");
        table.database = "sales";
        table.name = "items";
        table.primaryKey.add("id");
        var id = new TableSchema.Column();
        id.name = "id";
        id.nullable = false;
        id.type = TableSchema.Type.INT64;
        table.columns.add(id);
        return table;
    }

    private static SourcePosition position(int sequence) {
        return new SourcePosition(1, "MYSQL", "fixture-source",
                Map.of("gtidSet", OWNER + ":1-" + (100 + sequence), "serverUuid", OWNER,
                        "file", "binlog.000001", "offset", Integer.toString(120 + sequence * 100)));
    }

    private static SourceTransaction transaction(int sequence, int partition) {
        var tx = new SourceTransaction();
        int id = sequence * 100;
        do { tx.id = OWNER + ":" + id++; }
        while (Long.parseUnsignedLong(Codec.sha256(tx.id).substring(0, 8), 16) % 2 != partition);
        tx.streamGeneration = GENERATION;
        tx.position = position(sequence);
        var row = new Change();
        row.eventId = tx.id + ":0";
        row.tableId = TABLE.id;
        row.operation = Change.Operation.INSERT;
        row.after = List.of(Cell.value(Integer.toString(sequence + 1)));
        tx.changes.add(row);
        return tx;
    }

    private static void require(boolean condition, String failure) {
        if (!condition) throw new AssertionError(failure);
    }
}
