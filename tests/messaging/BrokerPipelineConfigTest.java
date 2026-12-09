package io.github.rivomesh;

import io.github.rivomesh.cdc.PublicationOwnership;
import io.github.rivomesh.cdc.MessagePublishers;
import io.github.rivomesh.cdc.TargetProduct;
import java.util.List;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class BrokerPipelineConfigTest {
    private static PipelineConfig config() {
        var task = new PipelineConfig();
        task.pipelineId = "pipeline";
        task.source.username = "reader";
        task.source.clusterId = "source";
        task.databases = List.of("orders", "inventory");
        var target = new PipelineConfig.Target();
        target.id = "pg";
        target.product = TargetProduct.PROVIDED_JDBC;
        target.url = "jdbc:postgresql://target/db";
        target.username = "writer";
        target.mappings.put("orders", "orders");
        target.mappings.put("inventory", "inventory");
        task.targets.add(target);
        return task;
    }

    @Test void brokerGapNoticeRequiresNativeReceipts(){
        PipelineConfig c=config();
        PipelineConfig.Target target=c.targets.getFirst();
        target.setProductId("RABBITMQ");
        target.url="amqp://broker:5672";
        target.username=null;
        target.messaging=new PipelineConfig.Messaging();
        target.messaging.stream="ORDERS";
        assertThrows(IllegalArgumentException.class,c::validate);
        target.username="publisher";
        target.messaging.gapNotice=true;
        assertEquals("DESTINATION_GAP_TARGET_UNSUPPORTED",
                assertThrows(IllegalArgumentException.class,c::validate).getMessage());
        target.password="fixture";
        target.messaging.setLegacyBrokerOption("rabbitReceiptStream",io.github.rivomesh.cdc.Codec.JSON.valueToTree(true));
        target.messaging.adminUrl="http://broker:15672";
        c.validate();
        String identity=c.fingerprint();
        target.messaging.gapNotice=false;
        c.validate();
        assertEquals(identity,c.fingerprint());

        target.setProductId("KAFKA");
        target.url="kafka://broker:9092";
        target.messaging.gapNotice=true;
        target.messaging.topic="business";
        assertEquals("DESTINATION_GAP_TARGET_UNSUPPORTED",
                assertThrows(IllegalArgumentException.class,c::validate).getMessage());
    }

    @Test void kafkaTopicAndSecurityProfilesRequireExplicitValidPlans(){
        PipelineConfig c=config();PipelineConfig.Target t=c.targets.get(0);t.setProductId("KAFKA");t.url="kafka://broker:9092";t.messaging=new PipelineConfig.Messaging();assertThrows(IllegalArgumentException.class,c::validate);t.messaging.topic="sales.events";c.validate();String fingerprint=c.fingerprint();t.messaging.securityProtocol="SASL_SSL";t.messaging.saslMechanism="SCRAM-SHA-512";assertThrows(IllegalArgumentException.class,c::validate);t.password="rotated-secret";c.validate();assertEquals(fingerprint,c.fingerprint());t.messaging.topic="other.events";assertNotEquals(fingerprint,c.fingerprint());
        t.messaging.saslMechanism="arbitrary-login-class";assertThrows(IllegalArgumentException.class,c::validate);
    }

    @Test void fixedKafkaAppendRequiresAnExternalJournalAndAnExplicitProfile() {
        var task = config();
        var target = task.targets.getFirst();
        target.setProductId("KAFKA");
        target.url = "kafka://broker:9092";
        target.password = "fixture-password";
        target.syncMode = PipelineConfig.SyncMode.INCREMENTAL_ONLY;
        target.messaging = new PipelineConfig.Messaging();
        target.messaging.topic = "changes";
        target.messaging.securityProtocol = "SASL_SSL";
        target.messaging.saslMechanism = "SCRAM-SHA-512";
        target.messaging.autoCreate = false;
        target.messaging.physicalTopic = new PublicationOwnership.Topic("a".repeat(64),
                org.apache.kafka.common.Uuid.randomUuid().toString());
        target.messaging.setLegacyBrokerOption("kafkaAppend",io.github.rivomesh.cdc.Codec.JSON.valueToTree(true));

        assertEquals("KAFKA_PHYSICAL_ROUTE_CONFIG_INVALID",
                assertThrows(IllegalArgumentException.class, task::validate).getMessage());
        task.journal.mode = "EXTERNAL";
        task.journal.url = "jdbc:postgresql://journal:5432/fixture";
        task.journal.username = "fixture";
        task.validate();
        assertTrue(target.fixedMessageAppend());

        target.messaging.setLegacyBrokerOption("kafkaAppend",io.github.rivomesh.cdc.Codec.JSON.valueToTree(false));
        assertEquals("KAFKA_PHYSICAL_ROUTE_CONFIG_INVALID",
                assertThrows(IllegalArgumentException.class, task::validate).getMessage());
    }

    @Test void pulsarRequiresPersistentTopicClusterAdminAndStableDurability(){
        PipelineConfig c=config();PipelineConfig.Target t=c.targets.get(0);t.setProductId("PULSAR");t.username=null;t.url="pulsar://broker:6650";t.messaging=new PipelineConfig.Messaging();assertThrows(IllegalArgumentException.class,c::validate);t.messaging.topic="persistent://public/default/sales";t.messaging.cluster="standalone";t.messaging.adminUrl="http://broker:8080";c.validate();String fingerprint=c.fingerprint();t.messaging.token="rotated";t.messaging.adminUrl="http://other-broker:8080";assertEquals(fingerprint,c.fingerprint());t.messaging.replicas=2;assertNotEquals(fingerprint,c.fingerprint());t.messaging.replicas=1;t.messaging.cluster="other";assertNotEquals(fingerprint,c.fingerprint());t.messaging.cluster="standalone";
        t.messaging.topic="non-persistent://public/default/sales";assertThrows(IllegalArgumentException.class,c::validate);t.messaging.topic="persistent://public/default/sales";t.url="pulsar+ssl://broker:6651";assertThrows(IllegalArgumentException.class,c::validate);t.messaging.adminUrl="https://broker:8443";c.validate();t.messaging.adminUrl="https://user:secret@broker:8443";assertThrows(IllegalArgumentException.class,c::validate);t.messaging.adminUrl="https://broker:8443";t.username="unused";assertThrows(IllegalArgumentException.class,c::validate);
    }

    @Test void pulsarPrivateCaRequiresTlsAndDoesNotReassignTheTopic(){
        PipelineConfig config=config();
        PipelineConfig.Target target=config.targets.get(0);
        target.setProductId("PULSAR");
        target.username=null;
        target.url="pulsar+ssl://broker:6651";
        target.messaging=new PipelineConfig.Messaging();
        target.messaging.adminUrl="https://broker:8443";
        target.messaging.cluster="standalone";
        target.messaging.topic="persistent://public/default/sales";
        config.validate();
        String original=config.fingerprint();
        target.messaging.tlsTrustCertsFilePath="/run/secrets/pulsar-ca.pem";
        config.validate();
        assertEquals(original,config.fingerprint());
        target.messaging.tlsTrustCertsFilePath="pulsar-ca.pem";
        assertEquals("PULSAR_TLS_TRUST_CONFIG_INVALID",assertThrows(IllegalArgumentException.class,config::validate).getMessage());
        target.messaging.tlsTrustCertsFilePath="/run/secrets/pulsar-ca.pem";
        target.url="pulsar://broker:6650";
        target.messaging.adminUrl="http://broker:8080";
        assertEquals("PULSAR_TLS_TRUST_CONFIG_INVALID",assertThrows(IllegalArgumentException.class,config::validate).getMessage());
    }

    @Test void rocketControllerIsOptInAndItsDurabilityClassCannotBeEditedIntoAnEstablishedTask()throws Exception{
        PipelineConfig config=config();
        PipelineConfig.Target rocket=config.targets.get(0);
        rocket.setProductId("ROCKETMQ");
        rocket.url="rocketmq://nameserver:9876";
        rocket.username=null;
        rocket.messaging=new PipelineConfig.Messaging();
        rocket.messaging.topic="sales";
        rocket.messaging.cluster="business";
        rocket.messaging.broker="broker-a";
        config.validate();
        String standalone=config.fingerprint();
        rocket.messaging.setLegacyBrokerOption("rocketmqControllerEndpoints",io.github.rivomesh.cdc.Codec.JSON.valueToTree(java.util.List.of("rocketmq://controller-1:9877")));
        assertEquals("ROCKETMQ_PROFILE_REQUIRES_PLAN",assertThrows(IllegalArgumentException.class,config::validate).getMessage());
        rocket.messaging.replicas=2;
        config.validate();
        String controller=config.fingerprint();
        assertNotEquals(standalone,controller);
        rocket.messaging.setLegacyBrokerOption("rocketmqControllerEndpoints",io.github.rivomesh.cdc.Codec.JSON.valueToTree(java.util.List.of("rocketmq://controller-2:9877","rocketmq://controller-3:9877")));
        config.validate();
        assertEquals(controller,config.fingerprint(),"Endpoint rotation retains the same attested durability class");
        for(String endpoint:java.util.List.of("http://controller-1:9877","rocketmq://user@controller:9877",
                "rocketmq://controller","rocketmq://controller:0","rocketmq://controller:9877/path",
                "rocketmq://controller:9877?redirect=other","rocketmq://controller:9877#fragment")){
            rocket.messaging.setLegacyBrokerOption("rocketmqControllerEndpoints",io.github.rivomesh.cdc.Codec.JSON.valueToTree(java.util.List.of(endpoint)));
            assertEquals("ROCKETMQ_CONTROLLER_ENDPOINTS_INVALID",assertThrows(IllegalArgumentException.class,config::validate).getMessage());
        }
        rocket.messaging.setLegacyBrokerOption("rocketmqControllerEndpoints",io.github.rivomesh.cdc.Codec.JSON.valueToTree(java.util.List.of("rocketmq://controller:9877","rocketmq://controller:9877")));
        assertEquals("ROCKETMQ_CONTROLLER_ENDPOINTS_INVALID",assertThrows(IllegalArgumentException.class,config::validate).getMessage());
        rocket.messaging.setLegacyBrokerOption("rocketmqControllerEndpoints",io.github.rivomesh.cdc.Codec.JSON.valueToTree(null));
        rocket.messaging.replicas=1;
        config.validate();
        assertEquals(standalone,config.fingerprint());
    }

    @Test void rocketUsesGenerationBoundNamesAndRejectsUnverifiedDurabilityAndCredentials(){
        PipelineConfig c=config();PipelineConfig.Target t=c.targets.get(0);t.setProductId("ROCKETMQ");t.url="rocketmq://nameserver:9876";t.username=null;t.messaging=new PipelineConfig.Messaging();t.messaging.topic="sales";t.messaging.cluster="business";t.messaging.broker="broker-a";c.validate();String original=c.fingerprint();t.messaging.endpoints.add("rocketmq://standby:9876");t.messaging.connectTimeoutMillis=8000;assertEquals(original,c.fingerprint());t.messaging.minimumRetentionHours++;assertNotEquals(original,c.fingerprint());t.messaging.minimumRetentionHours--;t.messaging.broker="broker-b";assertNotEquals(original,c.fingerprint());t.messaging.replicas=2;assertThrows(IllegalArgumentException.class,c::validate);t.messaging.replicas=1;t.password="unsupported-secret";assertThrows(IllegalArgumentException.class,c::validate);t.password=null;t.url="rocketmq://nameserver:9876/path";assertThrows(IllegalArgumentException.class,c::validate);
        String first=MessagePublishers.binding(c.pipelineId,t.id,"first"),second=MessagePublishers.binding(c.pipelineId,t.id,"second");assertNotEquals(io.github.rivomesh.transport.rocketmq.RocketTransport.physicalTopic("sales",first),io.github.rivomesh.transport.rocketmq.RocketTransport.physicalTopic("sales",second));assertEquals(io.github.rivomesh.transport.rocketmq.RocketTransport.physicalTopic("sales",first),io.github.rivomesh.transport.rocketmq.RocketTransport.physicalTopic("sales",first));
    }
    @Test void artemisRequiresRetainedQueuePrefixCredentialsAndOneLocalCopy(){
        PipelineConfig c=config();PipelineConfig.Target t=c.targets.get(0);t.setProductId("ACTIVEMQ_ARTEMIS");t.url="artemis://broker:61616";t.password="secret";t.messaging=new PipelineConfig.Messaging();t.messaging.stream="rivomesh";c.validate();String fingerprint=c.fingerprint();t.password="rotated";assertEquals(fingerprint,c.fingerprint());t.messaging.stream="other";assertNotEquals(fingerprint,c.fingerprint());t.messaging.stream="rivomesh";t.messaging.replicas=2;assertThrows(IllegalArgumentException.class,c::validate);t.messaging.replicas=1;t.messaging.endpoints.add("artemis://other:61616");assertThrows(IllegalArgumentException.class,c::validate);t.messaging.endpoints.clear();t.url="artemis://user:password@broker:61616";assertThrows(IllegalArgumentException.class,c::validate);
    }
    @Test void classicRequiresFixedAuthenticatedBrokerAndSeparateManagementEndpoint(){
        PipelineConfig c=config();PipelineConfig.Target t=c.targets.get(0);t.setProductId("ACTIVEMQ_CLASSIC");t.url="activemq://classic:61616";t.password="secret";t.messaging=new PipelineConfig.Messaging();t.messaging.stream="rivomesh";t.messaging.broker="rivomesh-core";t.messaging.adminUrl="http://classic:8161/api/jolokia/";c.validate();String fingerprint=c.fingerprint();t.password="rotated";t.messaging.adminUrl="https://classic:8162/api/jolokia/";assertEquals(fingerprint,c.fingerprint());t.messaging.stream="other";assertNotEquals(fingerprint,c.fingerprint());t.messaging.stream="rivomesh";t.messaging.endpoints.add("activemq://other:61616");assertThrows(IllegalArgumentException.class,c::validate);t.messaging.endpoints.clear();t.url="activemq://user:password@classic:61616";assertThrows(IllegalArgumentException.class,c::validate);t.url="activemq://classic:61616";t.messaging.adminUrl="http://classic:8161/api/jolokia/?operation=delete";assertThrows(IllegalArgumentException.class,c::validate);
    }
}
