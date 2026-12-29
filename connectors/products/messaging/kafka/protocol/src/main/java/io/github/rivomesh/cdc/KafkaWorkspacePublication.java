package io.github.rivomesh.cdc;

import io.github.rivomesh.api.TextStreamPublication;
import io.github.rivomesh.api.WorkspaceMutation;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

/** One explicit partition. The tail is a preflight observation, not a broker CAS. */
public final class KafkaWorkspacePublication extends TextStreamPublication implements WorkspaceMutation.GroupOffset {
    @Override public Descriptor descriptor() {
        return new Descriptor(product(),"mutation.plan",1,View.STREAM,java.util.Set.of(Action.PUBLISH,Action.OPERATE),1);
    }
    @Override public Value normalize(Value value) {
        if (!"offset".equals(value.nativeType())) return super.normalize(value);
        if (value.presence()!=Presence.VALUE || !"TEXT".equals(value.logicalType()) || !"UTF-8".equals(value.encoding())
                || value.text().length()>180) throw invalid();
        return value;
    }
    private static Value offset(String text) { return new Value("TEXT","offset","UTF-8",Presence.VALUE,text); }
    @Override public Item capture(Binding binding,String original,String replacement) throws Exception {
        if (binding.target().action()!=Action.OPERATE) return super.capture(binding,original,replacement);
        var change=KafkaOffsetChange.parse(original,replacement);
        String version=change.inspect(properties(binding),binding.resource());
        return new Item(binding.target().handle(),version,Map.of("value",offset(original)),Map.of("value",offset(replacement)));
    }
    private KafkaOffsetChange change(Item item) {
        return KafkaOffsetChange.parse(item.expected().get("value").text(),item.proposed().get("value").text());
    }
    @Override public Decision assess(Target target,List<Item> items) {
        if (target.action()!=Action.OPERATE) return super.assess(target,items);
        if (!product().equals(target.product()) || !"STREAM_OFFSET_V1".equals(target.schemaRevision())
                || items.size()!=1) throw invalid();
        var item=items.getFirst();
        if (!item.handle().equals(target.handle()) || !item.version().matches("[0-9a-f]{64}")) throw invalid();
        for (var fields:List.of(item.expected(),item.proposed()))
            if (!fields.keySet().equals(java.util.Set.of("value")) ||
                    !"offset".equals(normalize(fields.get("value")).nativeType())) throw invalid();
        change(item);
        return new Decision(java.util.Set.of(Path.SUBMIT,Path.DIRECT),java.util.Set.of(),Instant.MAX);
    }
    @Override protected String product() { return "KAFKA"; }
    @Override public Selector selector() { return Selector.PARTITION; }
    @Override public boolean usesSourceSettings() { return true; }
    @Override protected boolean validStream(String name) {
        return name.matches("[a-zA-Z0-9_-][a-zA-Z0-9._-]{0,248}") && !name.startsWith("__");
    }
    @Override protected boolean validSelector(String name) { return name.matches("0|[1-9][0-9]{0,5}"); }
    @Override protected void checkPosition(String version) {
        if (!version.matches("[a-f0-9]{64}:[0-9]{1,19}")) throw invalid();
    }
    @Override protected String command(Item item) {
        if ("offset".equals(item.expected().get("value").nativeType())) {
            var c=change(item);
            return "ALTER GROUP "+c.group()+" PARTITION "+c.partition()+" OFFSET "+c.before()+" -> "+c.after()
                    +(c.after()<c.before()?" (REPLAY)":" (SKIP)");
        }
        return "PRODUCE partition "+item.expected().get("value").text()+" <payload> · observed end offset "+
                item.version().substring(65);
    }
    private Properties properties(Binding binding) {
        if (!resourceHandle(binding.resource()).equals(binding.target().handle()) || binding.messageSettings()==null)
            throw invalid();
        var source=KafkaSourceProvider.profile(binding.messageSettings());
        KafkaCdcSource.validateConnection(source);
        var properties=KafkaCdcSource.connection(source);
        properties.put("request.timeout.ms","4000");
        properties.put("default.api.timeout.ms","5000");
        return properties;
    }
    private String observe(Properties properties,TopicPartition tp) throws Exception {
        var admin=Admin.create(properties);
        try {
            var cluster=admin.describeCluster().clusterId().get(5,TimeUnit.SECONDS);
            var topic=admin.describeTopics(List.of(tp.topic())).topicNameValues().get(tp.topic()).get(5,TimeUnit.SECONDS);
            if (cluster==null || cluster.isBlank() || topic.isInternal() || Uuid.ZERO_UUID.equals(topic.topicId())
                    || topic.partitions().stream().noneMatch(p->p.partition()==tp.partition())) throw invalid();
            long end=admin.listOffsets(Map.of(tp,OffsetSpec.latest())).partitionResult(tp).get(5,TimeUnit.SECONDS).offset();
            if (end<0) throw invalid();
            String identity=cluster+"/"+topic.topicId()+"/"+tp.partition();
            return Codec.sha256(identity.getBytes(StandardCharsets.UTF_8))+":"+end;
        } finally { admin.close(Duration.ofMillis(250)); }
    }
    @Override protected String position(Binding binding,String selector) throws Exception {
        return observe(properties(binding),new TopicPartition(binding.resource(),Integer.parseInt(selector)));
    }
    @Override public Receipt dispatch(Binding binding,Plan plan,String request,String node) throws Exception {
        validateBinding(binding,plan);
        var item=plan.items().getFirst();
        if (plan.target().action()==Action.OPERATE)
            return change(item).execute(properties(binding),binding.resource(),plan,request,node);
        var tp=new TopicPartition(binding.resource(),Integer.parseInt(item.expected().get("value").text()));
        var config=properties(binding);
        if (!item.version().equals(observe(config,tp)))
            return new Receipt(request,plan.id(),node,null,List.of(
                    new Result(item.handle(),State.REJECTED,null,"STREAM_POSITION_CHANGED")),Instant.now());
        config.put("acks","all");
        config.put("enable.idempotence","true");
        config.put("delivery.timeout.ms","8000");
        config.put("max.block.ms","5000");
        var producer=new KafkaProducer<>(config,new ByteArraySerializer(),new ByteArraySerializer());
        try {
            var bytes=item.proposed().get("value").text().getBytes(StandardCharsets.UTF_8);
            if (!Instant.now().isBefore(plan.expiresAt())) throw invalid();
            var ack=producer.send(new ProducerRecord<>(tp.topic(),tp.partition(),null,bytes)).get(10,TimeUnit.SECONDS);
            if (!tp.topic().equals(ack.topic()) || tp.partition()!=ack.partition() || !ack.hasOffset())
                throw new IllegalStateException("UNVERIFIED_PUBLICATION");
            return new Receipt(request,plan.id(),node,tp.partition()+":"+ack.offset(),
                    List.of(new Result(item.handle(),State.APPLIED,1L,"APPLIED")),Instant.now());
        } finally { producer.close(Duration.ofMillis(250)); }
    }
}
