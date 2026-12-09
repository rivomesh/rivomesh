package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import io.github.rivomesh.PipelineConfig;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static io.github.rivomesh.platform.PlatformTest.pipeline;
import static org.junit.jupiter.api.Assertions.*;

class MessageTaskBehaviorTest {
    @TempDir Path directory;

    private PlatformConfig config() { return PlatformTest.config(directory); }

    @Test void kafkaSubscriptionsCannotShareOnePhysicalTopicBehindDifferentMappings()throws Exception{
        PipelineConfig a=pipeline("kafkaone"),b=pipeline("kafkatwo");b.source.serverId++;
        for(PipelineConfig p:Arrays.asList(a,b)){p.journal.mode="EXTERNAL";p.journal.url="jdbc:postgresql://journal/db";p.journal.username="journal";PipelineConfig.Target t=p.targets.get(0);t.setProductId("KAFKA");t.url="kafka://broker:9092";t.messaging=new PipelineConfig.Messaging();t.messaging.topic="shared.events";}
        try(TaskService service=new TaskService(config(),new PlatformTest.Backend(),new PlatformTest.Workers())){
            service.create(Model.JSON.writeValueAsString(a),"kafka_one");assertEquals("DESTINATION_OVERLAP",assertThrows(TaskService.Conflict.class,()->service.create(Model.JSON.writeValueAsString(b),"kafka_two")).getMessage());b.targets.get(0).messaging.topic="different.events";service.create(Model.JSON.writeValueAsString(b),"kafka_different");
        }
    }
    @Test void pulsarDefaultPortAndDifferentMappingsCannotHideASharedPhysicalTopic()throws Exception{
        PipelineConfig a=pipeline("pulsarone"),b=pipeline("pulsartwo");b.source.serverId++;
        for(PipelineConfig p:Arrays.asList(a,b)){p.journal.mode="EXTERNAL";p.journal.url="jdbc:postgresql://journal/db";p.journal.username="journal";PipelineConfig.Target t=p.targets.get(0);t.setProductId("PULSAR");t.url=p==a?"pulsar://broker:6650":"pulsar://BROKER";t.username=null;t.password=null;t.messaging=new PipelineConfig.Messaging();t.messaging.topic="persistent://public/default/shared";t.messaging.cluster="standalone";t.messaging.adminUrl="http://broker:8080";}
        try(TaskService service=new TaskService(config(),new PlatformTest.Backend(),new PlatformTest.Workers())){service.create(Model.JSON.writeValueAsString(a),"pulsar_one");assertEquals("DESTINATION_OVERLAP",assertThrows(TaskService.Conflict.class,()->service.create(Model.JSON.writeValueAsString(b),"pulsar_two")).getMessage());}
    }
    @Test void destinationViewsExposeConsumerSetupWithoutSecretsOrMutableConfiguration()throws Exception{
        PipelineConfig p=pipeline("consumer_setup");p.source.password="private-source-password";p.journal.mode="EXTERNAL";p.journal.url="jdbc:postgresql://journal/db";p.journal.username="journal";p.journal.password="private-journal-password";PipelineConfig.Target t=p.targets.get(0);t.setProductId("PULSAR");t.url="pulsar://private-broker:6650";t.username=null;t.password=null;t.messaging=new PipelineConfig.Messaging();t.messaging.topic="persistent://public/default/sales";t.messaging.cluster="standalone";t.messaging.adminUrl="http://private-admin:8080";t.messaging.token="private-pulsar-token";
        try(TaskService service=new TaskService(config(),new PlatformTest.Backend(),new PlatformTest.Workers())){
            Map<String,Object> task=service.create(Model.JSON.writeValueAsString(p),"consumer_view");String json=Model.JSON.writeValueAsString(task);assertFalse(json.contains("private-"));
            @SuppressWarnings("unchecked")Map<String,Object> destination=(Map<String,Object>)((List<?>)task.get("destinations")).get(0);assertEquals("PULSAR",destination.get("product"));assertEquals("AT_LEAST_ONCE_EVENTS",destination.get("consistency"));assertEquals(t.messaging.topic,destination.get("resource"));
            @SuppressWarnings("unchecked")Map<String,String> mappings=(Map<String,String>)destination.get("mappings");mappings.put("orders","modified-view");assertFalse(Model.JSON.writeValueAsString(service.view(p.pipelineId)).contains("modified-view"));
        }
    }
}
