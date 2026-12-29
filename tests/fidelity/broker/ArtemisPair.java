import io.github.rivomesh.transport.artemis.ArtemisOriginal;
import org.apache.activemq.artemis.api.core.*;
import org.apache.activemq.artemis.api.core.client.*;
import org.apache.activemq.artemis.core.remoting.impl.netty.NettyConnectorFactory;
import java.time.Instant;
import java.util.*;

class ArtemisPair extends BrokerPairs {
    static ServerLocator locator(String port){
        return ActiveMQClient.createServerLocatorWithoutHA(new TransportConfiguration(
                NettyConnectorFactory.class.getName(),Map.of("host","127.0.0.1","port",Integer.parseInt(port))))
                .setUseGlobalPools(false).setUseTopologyForLoadBalancing(false).setReconnectAttempts(0);
    }
    static ClientSession session(ClientSessionFactory f)throws Exception{
        var s=f.createSession("fixture",System.getenv("ARTEMIS_PASSWORD"),false,false,false,false,0);
        s.start();
        return s;
    }
    static void test(ClientSession source,ClientSession dest,ClientSession audit,RoutingType mode)throws Exception{
        String address="orders"+mode;
        for(var s:List.of(source,dest))
            s.createQueue(new QueueConfiguration(address).setAddress(address).setRoutingType(mode).setAutoCreateAddress(true));
        try(var writer=source.createProducer(address);var reader=source.createConsumer(address);
            var relay=dest.createProducer(address);var check=audit.createConsumer(address)){
            long end=System.currentTimeMillis()+120000;
            var msg=source.createMessage(Message.BYTES_TYPE,true,end,System.currentTimeMillis(),(byte)5);
            msg.setRoutingType(mode);
            msg.putIntProperty("count",42);msg.putBytesProperty("binary",bin);
            msg.getBodyBuffer().writeBytes(bin);
            writer.send(msg);source.commit();
            for(int i=1;i<=2;i++){
                var input=reader.receive(5000);
                assert input!=null && input.getDeliveryCount()==i;
                var m=journal(ArtemisOriginal.capture("fixture",input));
                reject(()->ArtemisOriginal.project(dest,address,mode,m,Instant.ofEpochMilli(end)));
                reject(()->ArtemisOriginal.project(dest,address,mode==RoutingType.ANYCAST?RoutingType.MULTICAST:RoutingType.ANYCAST,m,Instant.now()));
                var bad=new io.github.rivomesh.api.NativeMessage(1,m.sourceId(),m.cursor(),null,m.payload(),m.headers(),
                        List.of(new io.github.rivomesh.api.NativeMessage.Attribute("count","amqp:uint",m.payload())),null,m.eventTime(),m.expiresAt(),m.delivery());
                reject(()->ArtemisOriginal.project(dest,address,mode,bad,Instant.now()));
                relay.send(ArtemisOriginal.project(dest,address,mode,m,Instant.now()));dest.commit();
                var result=check.receive(5000);
                assert result.getRoutingType()==mode && result.getAddress().equals(address);
                assert result.isDurable() && result.getPriority()==5 && result.getExpiration()==end;
                assert result.getObjectProperty("count").equals(42) && Arrays.equals(result.getBytesProperty("binary"),bin);
                var bytes=new byte[result.getBodyBuffer().readableBytes()];
                result.getBodyBuffer().readBytes(bytes);
                assert Arrays.equals(bin,bytes);
                result.acknowledge();audit.commit();
                input.acknowledge();
                if(i==1)source.rollback();else source.commit();
            }
        }
    }
    public static void main(String[] args)throws Exception{
        try(var a=locator(args[0]);var z=locator(args[1]);var f=a.createSessionFactory();var g=z.createSessionFactory();
            var source=session(f);var dest=session(g);var audit=session(g)){
            for(var mode:RoutingType.values())test(source,dest,audit,mode);
        }
        System.out.println("PASS ACTIVEMQ_ARTEMIS CORE ANYCAST, MULTICAST, binary, expiry and rollback");
    }
}
