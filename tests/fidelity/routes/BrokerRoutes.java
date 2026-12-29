import io.github.rivomesh.api.NativeMessage;
import io.github.rivomesh.cdc.*;
import io.github.rivomesh.PostgresqlMessageArchive;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;
import org.apache.pulsar.client.api.*;
import java.sql.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.TimeUnit;

public class BrokerRoutes {
    static final long TIME=1731234567890L;
    static final byte[] KEY={0,-1};
    static String endpoint;
    static ConsumerRecord<byte[],byte[]> read(String name,int p,long offset){
        try(var c=new KafkaConsumer<byte[],byte[]>(Map.of("bootstrap.servers",endpoint,"enable.auto.commit","false"),
                new ByteArrayDeserializer(),new ByteArrayDeserializer())){
            var tp=new TopicPartition(name,p);
            c.assign(List.of(tp));c.seek(tp,offset);
            for(int i=0;i<75;i++)for(var r:c.poll(Duration.ofMillis(400)))if(r.offset()==offset)return r;
            throw new AssertionError(name);
        }
    }
    static void reject(Runnable r){
        try{r.run();}catch(IllegalArgumentException e){return;}
        throw new AssertionError("expected rejection");
    }
    static String topic(String name){return "persistent://public/default/"+name;}
    public static void main(String[] args)throws Exception{
        endpoint=args[0];
        try(var admin=Admin.create(Map.of("bootstrap.servers",endpoint));
            var k=new KafkaProducer<byte[],byte[]>(Map.of("bootstrap.servers",endpoint,"acks","all"),
                new ByteArraySerializer(),new ByteArraySerializer());
            var ps=PulsarClient.builder().serviceUrl(args[1]).build();
            var db=DriverManager.getConnection("jdbc:postgresql://127.0.0.1:"+args[2]+"/postgres","postgres",System.getenv("POSTGRES_PASSWORD"))){
            admin.createTopics(List.of("kin","kout","frompg","fromp").stream().map(n->new NewTopic(n,2,(short)1).configs(Map.of("retention.ms","-1"))).toList()).all().get();
            PostgresqlMessageArchive.prepare(db);
            for(int part=0;part<2;part++){
                var original=new ProducerRecord<byte[],byte[]>("kin",part,TIME,part==0?null:KEY,part==0?null:new byte[0]);
                original.headers().add("a",KEY).add("a",null);
                k.send(original).get();
                var m=KafkaOriginal.capture("test",read("kin",part,0));
                reject(()->KafkaOriginal.project(m,"kout",2,1));
                reject(()->PulsarOriginal.properties(m,Integer.parseInt(m.cursor().substring(0,1))));
                for(int i=0;i<2;i++){
                    var again=OriginalUpgrade.roundTrip(KafkaOriginal.capture("test",read("kin",part,0)));
                    assert again.equals(m);
                    assert KafkaOriginal.publish(k,again,"kout",2).matches(m);
                    var r=read("kout",part,i);
                    assert r.timestamp()==TIME&&Arrays.equals(r.key(),original.key())&&Arrays.equals(r.value(),original.value());
                    assert Arrays.equals(r.headers().toArray(),original.headers().toArray());
                    PostgresqlMessageArchive.store(db,again);
                }
            }
            var saved=KafkaOriginal.capture("test",read("kin",0,0));
            try{
                PostgresqlMessageArchive.store(db,new NativeMessage(1,saved.sourceId(),saved.cursor(),saved.key(),
                    NativeMessage.Octets.of(KEY),saved.headers(),saved.properties(),null,saved.eventTime(),null,saved.delivery()));
                throw new AssertionError("cursor collision accepted");
            }catch(IllegalStateException expected){assert "MESSAGE_CURSOR_CONFLICT".equals(expected.getMessage());}
            try(var q=db.createStatement();var rows=q.executeQuery("select original from rm_original_message order by position_id")){
                for(int p=0;p<2;p++){
                    assert rows.next();
                    assert Codec.JSON.readValue(rows.getBytes(1),NativeMessage.class).equals(KafkaOriginal.capture("test",read("kin",p,0)));
                }
                assert !rows.next();
            }
            System.out.println("PASS Kafka RAW / PostgreSQL inbox");
            try(var q=db.createStatement();var rows=q.executeQuery("SELECT json_build_object('op','I','id',42,'amount',12345678901234567890.012300)::text")){
                assert rows.next();
                var env=OriginalUpgrade.roundTrip(PostgresqlMessageArchive.envelope("postgres","orders","lsn1",1,KEY,rows.getString(1),Instant.ofEpochMilli(TIME)));
                try{
                    PostgresqlMessageArchive.envelope("postgres","orders","lsn1",1,KEY,"{}",Instant.ofEpochMilli(TIME));
                    throw new AssertionError("missing event operation accepted");
                }catch(IllegalArgumentException expected){assert "MESSAGE_EVENT_INVALID".equals(expected.getMessage());}
                KafkaOriginal.publish(k,env,"frompg",2);
                var replay=OriginalUpgrade.roundTrip(PostgresqlMessageArchive.envelope("postgres","orders","lsn1",1,KEY,rows.getString(1),Instant.ofEpochMilli(TIME)));
                KafkaOriginal.publish(k,replay,"frompg",2);
                assert Arrays.equals(read("frompg",1,1).value(),env.payload().bytes());
                byte[] event=read("frompg",1,0).value();
                assert new String(event,java.nio.charset.StandardCharsets.UTF_8).contains("12345678901234567890.012300");
                assert Codec.JSON.readTree(event).at("/event/id").asInt()==42;
            }
            var input=ps.newProducer(Schema.STRING).topic(topic("pin")).enableBatching(false).create();
            var output=ps.newProducer(Schema.STRING).topic(topic("pout")).enableBatching(false).create();
            var c=ps.newConsumer(Schema.STRING).topic(topic("pin")).subscriptionName("fd").subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).subscribe();
            var verify=ps.newConsumer(Schema.STRING).topic(topic("pout")).subscriptionName("verify").subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).subscribe();
            input.newMessage().keyBytes(KEY).eventTime(TIME).property("a","v").value("中文").send();
            var rec=c.receive(10,TimeUnit.SECONDS);
            var m=PulsarOriginal.capture(rec,0,"input/0");
            reject(()->new PulsarOriginal.Binding("input/0","STRING","output/0","BYTES"));
            reject(()->PulsarOriginal.rebind(m,new PulsarOriginal.Binding("bad","STRING","dest","STRING")));
            var binding=new PulsarOriginal.Binding("input/0","STRING","output/0","STRING");
            for(int i=0;i<2;i++){
                var copy=OriginalUpgrade.roundTrip(PulsarOriginal.rebind(PulsarOriginal.capture(rec,0,"input/0"),binding));
                assert PulsarOriginal.publish(output,copy,0,"output/0",Schema.STRING).matches(m);
                var row=verify.receive(10,TimeUnit.SECONDS);
                assert row.getValue().equals("中文")&&row.getEventTime()==TIME&&Arrays.equals(row.getKeyBytes(),KEY)&&row.getProperty("a").equals("v");
                if(i==0){c.redeliverUnacknowledgedMessages();rec=c.receive(10,TimeUnit.SECONDS);}
            }

            System.out.println("PASS Pulsar STRING redelivery");
            var asBytes=OriginalUpgrade.roundTrip(PulsarOriginal.rebind(m,new PulsarOriginal.Binding("input/0","STRING","kafka/8","STRING")));
            var mapped=OriginalUpgrade.roundTrip(KafkaOriginal.schemaHeaders(asBytes));
            reject(()->PulsarOriginal.properties(new NativeMessage(1,m.sourceId(),m.cursor(),m.key(),m.payload(),m.headers(),
                m.properties(),null,"2026-01-01T00:00:00.000000001Z",null,m.delivery()),0));
            var attr=m.properties().getFirst();
            reject(()->PulsarOriginal.properties(new NativeMessage(1,m.sourceId(),m.cursor(),m.key(),m.payload(),
                List.of(attr,attr),List.of(),null,m.eventTime(),null,m.delivery()),0));
            KafkaOriginal.publish(k,mapped,"fromp",2);
            c.redeliverUnacknowledgedMessages();
            var retried=c.receive(10,TimeUnit.SECONDS);
            var retriedCopy=PulsarOriginal.rebind(PulsarOriginal.capture(retried,0,"input/0"),new PulsarOriginal.Binding("input/0","STRING","kafka/8","STRING"));
            KafkaOriginal.publish(k,KafkaOriginal.schemaHeaders(retriedCopy),"fromp",2);
            c.acknowledge(retried);
            var r=read("fromp",0,0);
            var duplicate=read("fromp",0,1);
            assert Arrays.equals(r.value(),duplicate.value()) && Arrays.equals(r.headers().toArray(),duplicate.headers().toArray());
            assert Arrays.equals(r.value(),m.payload().bytes())&&Arrays.equals(r.headers().lastHeader("a").value(),new byte[]{118});
            var cross=ps.newProducer(Schema.STRING).topic(topic("cross")).enableBatching(false).create();
            var check=ps.newConsumer(Schema.STRING).topic(topic("cross")).subscriptionName("back").subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).subscribe();
            var raw=OriginalUpgrade.roundTrip(KafkaOriginal.capture("test",r));
            reject(()->KafkaOriginal.resolveHeader(raw,"kafka/7"));
            var back=OriginalUpgrade.roundTrip(PulsarOriginal.rebind(KafkaOriginal.resolveHeader(raw,"kafka/8"),
                new PulsarOriginal.Binding("kafka/8","STRING","cross/0","STRING")));
            PulsarOriginal.publish(cross,back,0,"cross/0",Schema.STRING);
            var arrived=check.receive(10,TimeUnit.SECONDS);
            assert Arrays.equals(arrived.getData(),r.value())&&arrived.getEventTime()==TIME&&arrived.getProperty("a").equals("v");
            var reread=KafkaOriginal.capture("test",read("fromp",0,0));
            var again=PulsarOriginal.rebind(KafkaOriginal.resolveHeader(reread,"kafka/8"),
                new PulsarOriginal.Binding("kafka/8","STRING","cross/0","STRING"));
            PulsarOriginal.publish(cross,again,0,"cross/0",Schema.STRING);
            var second=check.receive(10,TimeUnit.SECONDS);
            assert Arrays.equals(second.getData(),arrived.getData()) && second.getEventTime()==TIME && second.getProperty("a").equals("v");
            System.out.println("PASS four cross-route replays, cursor conflict and malformed event rejection");
            var batched=ps.newProducer(Schema.BYTES).topic(topic("batch")).enableBatching(true)
                .batchingMaxPublishDelay(1,TimeUnit.SECONDS).create();
            var bc=ps.newConsumer(Schema.BYTES).topic(topic("batch")).subscriptionName("probe")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).subscribe();
            for(int i=0;i<2;i++)batched.newMessage().eventTime(TIME).value(KEY).sendAsync();
            batched.flush();
            var part=bc.receive(10,TimeUnit.SECONDS);
            reject(()->PulsarOriginal.capture(part,0,"batch/0"));
            input.newMessage().deliverAt(System.currentTimeMillis()-100).eventTime(TIME).value("scheduled").send();
            var scheduled=c.receive(10,TimeUnit.SECONDS);
            reject(()->PulsarOriginal.capture(scheduled,0,"input/0"));
            System.out.println("PASS batch, delay, collision, schema conflict and nanosecond guards");
            System.out.println("PASS Kafka <-> Pulsar and event envelope");
        }
    }
}
