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
            admin.createTopics(List.of(new NewTopic(topic,1,(short)1))).all().get();
            config.put("key.serializer","org.apache.kafka.common.serialization.ByteArraySerializer");
            config.put("value.serializer","org.apache.kafka.common.serialization.ByteArraySerializer");
            try(var writer = new KafkaProducer<byte[],byte[]>(config)){
                for(var data:List.of(new byte[]{42},new byte[9000]))
                    writer.send(new ProducerRecord<>(topic,0,null,data)).get();
            }
            admin.alterConsumerGroupOffsets(group,Map.of(partition,new OffsetAndMetadata(1))).all().get();
            var before = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get();
            var members = admin.describeConsumerGroups(List.of(group)).all().get().get(group).members();
            var settings = new KafkaMessagePublisher.Settings("probe","kafka://"+args[0],null,null,List.of(),
                    topic,1,65536,3000,8000,"PLAINTEXT",null,null,false,false,null,1,false);
            var reader = new KafkaWorkspaceReader(settings);
            var request = new MessageBrowse.Cursor(topic,0,"0",2);
            var metadata = reader.read(request,(t,p)->MessageBrowse.Access.METADATA);
            if(metadata.size()!=2 || metadata.stream().anyMatch(m->m.base64()!=null))throw new AssertionError();
            var records = reader.read(request,(t,p)->MessageBrowse.Access.BODY);
            if(records.size()!=2 || !"Kg==".equals(records.getFirst().base64()) || !records.getLast().clipped()
                    || !records.getLast().position().equals("1"))throw new AssertionError();
            try { reader.read(request,(t,p)->MessageBrowse.Access.NONE); throw new AssertionError(); }
            catch(SecurityException expected){}
            if(!before.equals(admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get())
                    || !members.equals(admin.describeConsumerGroups(List.of(group)).all().get().get(group).members()))
                throw new AssertionError("group changed");
            System.out.println("PASS Kafka metadata, bounded body, partition offsets and group membership");
        }
    }
}
