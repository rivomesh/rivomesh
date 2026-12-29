import io.github.rivomesh.cdc.KafkaMessagePublisher;
import io.github.rivomesh.cdc.KafkaWorkspaceReader;
import io.github.rivomesh.api.MessageBrowse;
import java.util.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;

public class KafkaBrowseProbe {
    public static void main(String[] args) throws Exception {
        var topic = "fixture";
        var group = "verification";
        var partition = new TopicPartition(topic, 0);
        var config = new Properties();
        config.put("bootstrap.servers",args[0]);
        config.put("default.api.timeout.ms","45000");
        try(var admin = Admin.create(config)){
            if(args.length==3 && args[1].equals("active")) {
                config.put("group.id","busy");
                config.put("enable.auto.commit","false");
                try(var consumer=new org.apache.kafka.clients.consumer.KafkaConsumer<>(config,
                        new org.apache.kafka.common.serialization.ByteArrayDeserializer(),
                        new org.apache.kafka.common.serialization.ByteArrayDeserializer())) {
                    consumer.subscribe(List.of(topic));
                    while(consumer.assignment().isEmpty()) consumer.poll(java.time.Duration.ofMillis(250));
                    consumer.commitSync(Map.of(partition,new OffsetAndMetadata(1)));
                    java.nio.file.Files.createFile(java.nio.file.Path.of(args[2]));
                    while(System.in.available()==0) consumer.poll(java.time.Duration.ofMillis(200));
                }
                return;
            }
            if(args.length==2 && args[1].equals("published")) {
                var changed=admin.listConsumerGroupOffsets("rewind-test").partitionsToOffsetAndMetadata().get().get(partition);
                if (changed.offset()!=1 || !changed.metadata().startsWith("rivomesh-"))
                    throw new AssertionError("missing independent offset readback");
                System.out.println("PASS Kafka offset readback from independent admin");
                var target=new TopicPartition("published",1);
                try(var consumer=new org.apache.kafka.clients.consumer.KafkaConsumer<>(config,
                        new org.apache.kafka.common.serialization.ByteArrayDeserializer(),
                        new org.apache.kafka.common.serialization.StringDeserializer())) {
                    consumer.assign(List.of(target));
                    consumer.seek(target,0);
                    var seen=new ArrayList<String>();
                    for(int i=0;i<8 && seen.size()<4;i++)
                        consumer.poll(java.time.Duration.ofSeconds(1)).forEach(r->seen.add(r.value()));
                    var other=new TopicPartition("published",0);
                    var ends=consumer.endOffsets(List.of(target,other));
                    if(!seen.equals(Collections.nCopies(4,"隔离测试")) || ends.get(target)!=4 || ends.get(other)!=0)
                        throw new AssertionError("unexpected publication count or payload");
                }
                System.out.println("PASS Kafka independent partition readback");
                return;
            }
            if(args.length==2) {
                var offsets=admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get();
                if(offsets.size()!=1 || offsets.get(partition).offset()!=1
                        || !admin.describeConsumerGroups(List.of(group)).all().get().get(group).members().isEmpty())
                    throw new AssertionError("HTTP browsing changed group");
                System.out.println("PASS Kafka group position and membership after HTTP directory and cursor");
                return;
            }
            admin.createTopics(List.of(new NewTopic("published",2,(short)1),new NewTopic(topic,1,(short)1),new NewTopic("boundary",1,(short)1),new NewTopic("paged",51,(short)1))).all().get();
            config.put("key.serializer","org.apache.kafka.common.serialization.ByteArraySerializer");
            config.put("value.serializer","org.apache.kafka.common.serialization.ByteArraySerializer");
            try(var writer = new KafkaProducer<byte[],byte[]>(config)){
                for(var data:List.of(new byte[]{42},new byte[9000]))
                    writer.send(new ProducerRecord<>(topic,0,null,data)).get();
                for (int size : List.of(5999,6000,6001)) {
                    var data = new byte[size];
                    Arrays.fill(data, (byte)size);
                    var key = "fixture-private-key".getBytes(java.nio.charset.StandardCharsets.UTF_8);
                    var record = new ProducerRecord<byte[],byte[]>("boundary",0,key,data);
                    record.headers().add("fixture-private-header",key);
                    writer.send(record).get();
                }
            }
            admin.alterConsumerGroupOffsets(group,Map.of(partition,new OffsetAndMetadata(1))).all().get();
            admin.alterConsumerGroupOffsets("rewind-test",Map.of(partition,new OffsetAndMetadata(1))).all().get();
            var before = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get();
            var members = admin.describeConsumerGroups(List.of(group)).all().get().get(group).members();
            var settings = new KafkaMessagePublisher.Settings("probe","kafka://"+args[0],null,null,List.of(),
                    topic,1,65536,3000,8000,"PLAINTEXT",null,null,false,false,null,1,false);
            var reader = new KafkaWorkspaceReader(settings);
            var request = new MessageBrowse.Cursor(topic,0,"0",2);
            var metadata = reader.read(request,(t,p)->MessageBrowse.Access.METADATA);
            var timed = reader.read(new MessageBrowse.Cursor(topic,0,"@"+metadata.getFirst().timestamp(),2),
                    (t,p)->MessageBrowse.Access.METADATA);
            if (!timed.equals(metadata)) throw new AssertionError("timestamp lookup");
            if(metadata.size()!=2 || metadata.stream().anyMatch(m->m.base64()!=null))throw new AssertionError();
            var records = reader.read(request,(t,p)->MessageBrowse.Access.BODY);
            if(records.size()!=2 || !"Kg==".equals(records.getFirst().base64()) || !records.getLast().clipped()
                    || !records.getLast().position().equals("1"))throw new AssertionError();
            var boundary = new KafkaWorkspaceReader(new KafkaMessagePublisher.Settings(
                    "probe","kafka://"+args[0],null,null,List.of(),"boundary",1,65536,3000,8000,
                    "PLAINTEXT",null,null,false,false,null,1,false));
            for (int offset=0; offset<3; offset++) {
                int size = 5999+offset;
                var cursor = new MessageBrowse.Cursor("boundary",0,Integer.toString(offset),1);
                var item = boundary.read(cursor,(t,p)->MessageBrowse.Access.BODY).getFirst();
                byte[] expected = new byte[Math.min(size,6000)];
                Arrays.fill(expected,(byte)size);
                if (item.bytes()!=size || item.clipped()!=(size>6000)
                        || !Arrays.equals(expected,Base64.getDecoder().decode(item.base64())))
                    throw new AssertionError("payload boundary "+size);
                var hidden = boundary.read(cursor,(t,p)->MessageBrowse.Access.METADATA).getFirst();
                if (hidden.bytes()!=size || hidden.base64()!=null || hidden.clipped())
                    throw new AssertionError("metadata boundary "+size);
            }
            try { reader.read(request,(t,p)->MessageBrowse.Access.NONE); throw new AssertionError(); }
            catch(SecurityException expected){}
            if(!before.equals(admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get())
                    || !members.equals(admin.describeConsumerGroups(List.of(group)).all().get().get(group).members()))
                throw new AssertionError("group changed");
            System.out.println("PASS Kafka metadata, bounded body, partition offsets and group membership");
        }
    }
}
