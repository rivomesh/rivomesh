import io.github.rivomesh.cdc.EmqxOriginal;
import org.eclipse.paho.mqttv5.client.*;
import org.eclipse.paho.mqttv5.client.persist.MemoryPersistence;
import org.eclipse.paho.mqttv5.common.*;
import org.eclipse.paho.mqttv5.common.packet.*;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;

class MqttPair extends BrokerPairs {
    static final String topic="orders/new";
    static final List<UserProperty> props=List.of(new UserProperty("color","red"),new UserProperty("color","blue"));
    static MqttClient open(String port,String id)throws Exception{
        var client=new MqttClient("tcp://127.0.0.1:"+port,id,new MemoryPersistence());
        var options=new MqttConnectionOptions();
        options.setCleanStart(!id.equals("relay"));options.setSessionExpiryInterval(120L);
        client.setTimeToWait(10000);client.connect(options);
        return client;
    }
    static BlockingQueue<MqttMessage> listen(MqttClient client)throws Exception{
        var q=new LinkedBlockingQueue<MqttMessage>();
        var sub=new MqttSubscription(topic,1);sub.setRetainAsPublished(true);sub.setRetainHandling(2);
        client.subscribe(new MqttSubscription[]{sub},new IMqttMessageListener[]{(t,m)->q.add(m)});
        return q;
    }
    static void close(MqttClient c)throws Exception{c.disconnect();c.close();}
    public static void main(String[] args){
        try{run(args);}catch(Throwable e){e.printStackTrace();System.exit(1);}
    }
    static void run(String[] args)throws Exception{
        var source=open(args[0],"producer");var relay=open(args[0],"relay");
        var target=open(args[1],"writer");var audit=open(args[1],"audit");
        relay.setManualAcks(true);
        var in=listen(relay);var out=listen(audit);
        var p=new MqttProperties();p.setUserProperties(props);p.setMessageExpiryInterval(120L);
        p.setCorrelationData(bin);p.setResponseTopic("reply");
        source.publish(topic,new MqttMessage(bin,1,true,p));
        var msg=in.poll(10,TimeUnit.SECONDS);
        var received=Instant.now();
        var original=journal(EmqxOriginal.capture("test","1",topic,msg,received));
        reject(()->EmqxOriginal.project(topic,original,received.plusSeconds(120)));
        reject(()->EmqxOriginal.project("other",original,received));
        for(int i=0;i<2;i++){
            target.publish(topic,EmqxOriginal.project(topic,original,Instant.now()));
            var r=out.poll(10,TimeUnit.SECONDS);
            assert r.isRetained() && r.getQos()==1 && Arrays.equals(r.getPayload(),bin);
            assert props.equals(r.getProperties().getUserProperties());
            assert r.getProperties().getResponseTopic().equals("reply") && Arrays.equals(bin,r.getProperties().getCorrelationData());
            assert r.getProperties().getMessageExpiryInterval()<120;
            if(i==0){
                relay.disconnectForcibly(0,100,false);
                var opts=new MqttConnectionOptions();opts.setCleanStart(false);opts.setSessionExpiryInterval(120L);
                assert relay.connectWithResult(opts).getSessionPresent();
                var retry=in.poll(10,TimeUnit.SECONDS);
                assert retry!=null && retry.getQos()==1 && retry.getId()==msg.getId() && Arrays.equals(retry.getPayload(),bin);
            }else{
                relay.messageArrivedComplete(msg.getId(),1);
            }
        }
        for(var c:List.of(source,relay,target,audit))close(c);
        System.out.println("PASS EMQX MQTT5 QoS1 reconnect, retain, repeated user properties, binary and expiry");
    }
}
