package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import java.util.List;
import java.util.UUID;
import org.apache.kafka.common.Uuid;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class KafkaNoticeWriterReviewTest {
    private static final String CLUSTER=Codec.sha256("KAFKA:reviewed");
    private static final String TOPIC=Uuid.randomUuid().toString();

    @Test void validatesPrivateBootstrapsAndTransportBeforeConnecting()throws Exception{
        List<String> endpoints=List.of("localhost:9093","[::1]:9094");
        assertTrue(KafkaNoticeProtocol.validWriter(CLUSTER,TOPIC,endpoints,"writer","distinct-password"));
        for(String invalid:List.of("host","host:0","host:65536","kafka://host:9092","user@host:9092","host:9092/api","host:9092?secret=true"))
            assertFalse(KafkaNoticeProtocol.validWriter(CLUSTER,TOPIC,List.of(invalid),"writer","distinct-password"));
        assertFalse(KafkaNoticeProtocol.validWriter(CLUSTER,TOPIC,List.of("host:9092","host:9092"),"writer","distinct-password"));
        assertFalse(KafkaNoticeProtocol.validWriter(CLUSTER,Uuid.ZERO_UUID.toString(),endpoints,"writer","distinct-password"));
        PipelineConfig.Target target=new PipelineConfig.Target();target.setProductId("KAFKA");target.id="destination";
        target.messaging=new PipelineConfig.Messaging();
        target.messaging.topic="business";target.username="reviewer";target.password="reviewer-password";
        var task=new MessageNoticePlanning.TaskScope("task","node",id(),id(),id());
        var reservation=new MessageNoticePlanning.TopicReservation(id(),"task","destination","notice",CLUSTER,TOPIC);
        var identity=new MessageNoticePlanning.CatalogIdentity(Codec.sha256("business"),Codec.sha256("notice"));
        var plan=new MessageNoticePlanning.Prepared(task,new MessageNoticePlanning.Administrator("admin",id()),"prior_test","admin",
                Codec.sha256("prior"),reservation,null,Codec.sha256("notice"),Codec.sha256("payload"),identity);
        assertEquals("KAFKA_NOTICE_WRITER_SCRAM_TLS_REQUIRED",MessageNoticePlanning.inspectWriter(
                target,plan,CLUSTER,TOPIC,endpoints,"writer","distinct-password").code());
        target.messaging.securityProtocol="SASL_SSL";target.messaging.saslMechanism="SCRAM-SHA-512";
        assertEquals("KAFKA_NOTICE_WRITER_CREDENTIAL_REUSED",MessageNoticePlanning.inspectWriter(
                target,plan,CLUSTER,TOPIC,endpoints,"reviewer","distinct-password").code());
        assertEquals("KAFKA_NOTICE_WRITER_CREDENTIAL_REUSED",MessageNoticePlanning.inspectWriter(
                target,plan,CLUSTER,TOPIC,endpoints,"writer","reviewer-password").code());
        assertEquals("KAFKA_NOTICE_WRITER_SCOPE_UNVERIFIED",MessageNoticePlanning.inspectWriter(
                target,plan,CLUSTER,Uuid.randomUuid().toString(),endpoints,"writer","distinct-password").code());
    }

    private static String id(){return UUID.randomUUID().toString();}
}
