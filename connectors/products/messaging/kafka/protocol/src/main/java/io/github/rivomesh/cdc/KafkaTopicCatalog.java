package io.github.rivomesh.cdc;

import io.github.rivomesh.api.MessageSourceProvider.CatalogResource;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ListTopicsOptions;

import io.github.rivomesh.api.MessageDirectory.*;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import java.util.*;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;

/** Existing-topic metadata using the selected Kafka connection profile. */
final class KafkaTopicCatalog {
    private static final int REQUEST_MILLIS = 4000;
    private static final int CONNECT_MILLIS = 1500;

    private KafkaTopicCatalog() {}

    static List<CatalogResource> list(Properties properties) throws Exception {
        properties.setProperty(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, Integer.toString(REQUEST_MILLIS));
        properties.setProperty(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, Integer.toString(REQUEST_MILLIS));
        properties.setProperty(AdminClientConfig.SOCKET_CONNECTION_SETUP_TIMEOUT_MS_CONFIG, Integer.toString(CONNECT_MILLIS));
        properties.setProperty(AdminClientConfig.ENABLE_METRICS_PUSH_CONFIG, "false");
        var admin = Admin.create(properties);
        try {
            // The all-topics metadata request has no requested name and cannot create a topic.
            var options = new ListTopicsOptions().listInternal(false).timeoutMs(REQUEST_MILLIS);
            return admin.listTopics(options).listings().get(REQUEST_MILLIS, TimeUnit.MILLISECONDS).stream()
                    .map(topic -> new CatalogResource(topic.name(), topic.isInternal())).toList();
        } finally {
            admin.close(Duration.ZERO);
        }
    }

    static Page explore(Properties settings, Request request) throws Exception {
        return explore(settings, request, null);
    }

    static Page explore(Properties settings, Request request, String group) throws Exception {
        if (group!=null && request.kind()!=Kind.TOPIC) throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
        if (request.kind()!=Kind.ROOT && request.kind()!=Kind.TOPIC)
            throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
        var names=list(settings).stream().filter(t->!t.internal()).map(CatalogResource::name).sorted().toList();
        if (request.kind()==Kind.ROOT)
            return Page.of(request,names.stream().map(name->new Item(Kind.TOPIC,name,true,Map.of())).toList());
        String topic=request.name();
        if (!names.contains(topic)) throw new SecurityException("FORBIDDEN");
        var admin=Admin.create(settings);
        try {
            var partitions=admin.describeTopics(List.of(topic)).allTopicNames()
                    .get(REQUEST_MILLIS,TimeUnit.MILLISECONDS).get(topic).partitions().stream()
                    .sorted(Comparator.comparingInt(p -> p.partition())).toList();
            if (partitions.size()>100_000) throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
            if (request.offset()>=partitions.size()) return Page.of(request,List.of());
            var window=partitions.subList(request.offset(),Math.min(request.offset()+50,partitions.size()));
            var starts=new HashMap<TopicPartition,OffsetSpec>();
            var ends=new HashMap<TopicPartition,OffsetSpec>();
            for (var part:window) {
                var tp=new TopicPartition(topic,part.partition());
                starts.put(tp,OffsetSpec.earliest());
                ends.put(tp,OffsetSpec.latest());
            }
            long deadline=System.nanoTime()+TimeUnit.MILLISECONDS.toNanos(REQUEST_MILLIS);
            var first=admin.listOffsets(starts);
            var last=admin.listOffsets(ends);
            Map<TopicPartition,org.apache.kafka.clients.consumer.OffsetAndMetadata> commits=Map.of();
            String problem=null;
            if (group!=null) {
                // Never join the group or fetch unrelated topics. Bound the lookup to this page.
                var spec=new org.apache.kafka.clients.admin.ListConsumerGroupOffsetsSpec()
                        .topicPartitions(List.copyOf(ends.keySet()));
                try {
                    commits=admin.listConsumerGroupOffsets(Map.of(group,spec))
                            .partitionsToOffsetAndMetadata(group)
                            .get(Math.max(0L,deadline-System.nanoTime()),TimeUnit.NANOSECONDS);
                } catch (TimeoutException timeout) {
                    problem="TIMEOUT";
                } catch (ExecutionException failure) {
                    problem=failure.getCause() instanceof AuthorizationException ? "FORBIDDEN"
                            : failure.getCause() instanceof org.apache.kafka.common.errors.TimeoutException ? "TIMEOUT"
                            : failure.getCause() instanceof org.apache.kafka.common.errors.GroupIdNotFoundException
                            ? "MISSING" : "UNAVAILABLE";
                }
            }
            var items=new ArrayList<Item>();
            for (var part:window) {
                var tp=new TopicPartition(topic,part.partition());
                var fields=new TreeMap<String,String>();
                fields.put("leader",part.leader()==null?"—":String.valueOf(part.leader().id()));
                fields.put("replicas",String.valueOf(part.replicas().size()));
                fields.put("isr",String.valueOf(part.isr().size()));
                fields.put("earliestOffset",offset(first.partitionResult(tp),deadline));
                fields.put("endOffset",offset(last.partitionResult(tp),deadline));
                if (group!=null) {
                    var value=commits.get(tp);
                    String committed=problem!=null ? problem : value==null || value.offset()<0
                            ? "MISSING" : Long.toString(value.offset());
                    fields.put("committedOffset",committed);
                    fields.put("offsetLag",lag(fields.get("earliestOffset"),fields.get("endOffset"),committed));
                }
                items.add(new Item(Kind.PARTITION,String.valueOf(part.partition()),false,fields));
            }
            int end=request.offset()+items.size();
            return new Page(List.copyOf(items),end<partitions.size()?end:null,java.time.Instant.now().toString());
        } finally {
            admin.close(Duration.ZERO);
        }
    }

    static String lag(String earliest,String end,String committed) {
        for (String value:List.of(committed,end,earliest))
            if (!value.matches("[0-9]+")) return value;
        long position=Long.parseLong(committed), high=Long.parseLong(end);
        if (position<Long.parseLong(earliest) || position>high) return "OUT_OF_RANGE";
        return Long.toString(high-position);
    }

    // Both listOffsets calls share one deadline across the page. Keep completed siblings.
    static String offset(KafkaFuture<ListOffsetsResultInfo> future,long deadline) throws InterruptedException {
        try {
            var result=future.get(Math.max(0L,deadline-System.nanoTime()),TimeUnit.NANOSECONDS);
            return result.offset()<0 ? "MISSING" : Long.toString(result.offset());
        } catch (TimeoutException timeout) {
            return "TIMEOUT";
        } catch (ExecutionException failure) {
            if (failure.getCause() instanceof AuthorizationException) return "FORBIDDEN";
            if (failure.getCause() instanceof org.apache.kafka.common.errors.TimeoutException) return "TIMEOUT";
            return "UNAVAILABLE";
        }
    }
}
