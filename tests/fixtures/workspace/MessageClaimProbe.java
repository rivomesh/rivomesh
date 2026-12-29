package io.github.rivomesh.platform;

import java.nio.file.Path;
import java.util.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;

public class MessageClaimProbe {
    public static void main(String[] args) throws Exception {
        var config = new Properties();
        config.put("bootstrap.servers",args[0]);
        config.put("key.serializer","org.apache.kafka.common.serialization.ByteArraySerializer");
        config.put("value.serializer","org.apache.kafka.common.serialization.ByteArraySerializer");
        config.put("enable.idempotence","true");
        config.put("acks","all");
        var partition = new TopicPartition("send-once",0);
        var directory = Path.of(args[1]);
        var request=UUID.randomUUID();
        var owner=new WorkspaceWriteStore(directory,"fixture");
        var digest="a".repeat(64);
        try (var admin=Admin.create(config);var sender=new KafkaProducer<byte[],byte[]>(config)) {
            admin.createTopics(List.of(new NewTopic(partition.topic(),1,(short)1))).all().get();
            WorkspacePublication.Send lost = () -> {
                sender.send(new ProducerRecord<>(partition.topic(),0,null,new byte[]{1})).get();
                throw new java.io.IOException("simulate response loss");
            };
            try {
                WorkspacePublication.once(owner,request,digest,()->{throw new SecurityException();},lost);
                throw new AssertionError("missing permission");
            } catch (SecurityException expected) {}
            var first=WorkspacePublication.once(owner,request,digest,()->{},lost);
            var reopened=new WorkspaceWriteStore(directory,"fixture");
            var second=WorkspacePublication.once(reopened,request,digest,()->{},lost);
            if (first.confirmed() || !second.equals(first)) throw new AssertionError();
            try {
                WorkspacePublication.once(reopened,request,"b".repeat(64),()->{},lost);
                throw new AssertionError("changed request");
            } catch (IllegalArgumentException expected) {}
            var normal=UUID.randomUUID();
            WorkspacePublication.Send send=()->sender.send(new ProducerRecord<>(partition.topic(),0,null,new byte[]{2})).get().offset();
            var success=WorkspacePublication.once(owner,normal,digest,()->{},send);
            if (!success.confirmed() || success.position()!=1 ||
                    !success.equals(WorkspacePublication.once(reopened,normal,digest,()->{},send))) throw new AssertionError();
            long offset=admin.listOffsets(Map.of(partition,OffsetSpec.latest())).all().get().get(partition).offset();
            if(offset!=2)throw new AssertionError("unexpected send count "+offset);
            System.out.println("PASS Kafka lost response, durable claim, content mismatch, confirmed replay and exact broker count");
        }
    }
}
