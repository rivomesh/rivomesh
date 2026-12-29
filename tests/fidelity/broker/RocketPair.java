import io.github.rivomesh.transport.rocketmq.RocketOriginal;
import org.apache.rocketmq.client.consumer.*;
import org.apache.rocketmq.client.producer.*;
import org.apache.rocketmq.common.message.*;
import java.time.Instant;
import java.util.*;

class RocketPair extends BrokerPairs {
    static MessageExt read(DefaultMQPullConsumer c,MessageQueue q,long offset)throws Exception{
        for(int i=0;i<40;i++){
            var batch=c.pull(q,"*",offset,1,4000);
            if(batch.getPullStatus()==PullStatus.FOUND)return batch.getMsgFoundList().getFirst();
            Thread.sleep(200);
        }
        throw new AssertionError(q);
    }
    public static void main(String[] args)throws Exception{
        var p=new DefaultMQProducer("fixture");
        var c=new DefaultMQPullConsumer("orders");
        for(var client:List.of(p,c)){
            client.setNamesrvAddr("127.0.0.1:"+args[0]);
            client.setVipChannelEnabled(false);
            client.setInstanceName(UUID.randomUUID().toString());
        }
        p.start();c.start();
        try{
            var source=new MessageQueue("OrdersIn","rivomesh-broker",1);
            var dest=new MessageQueue("OrdersOut","rivomesh-broker",1);
            for(var queue:List.of(source,dest)){
                for(int attempt=0;;attempt++){
                    try{
                        if(p.fetchPublishMessageQueues(queue.getTopic()).contains(queue))break;
                    }catch(org.apache.rocketmq.client.exception.MQClientException missing){
                        if(attempt>=40)throw missing;
                    }
                    if(attempt>=40)throw new AssertionError(queue);
                    Thread.sleep(1000);
                }
                assert c.fetchSubscribeMessageQueues(queue.getTopic()).contains(queue);
            }
            for(int k=0;k<2;k++){
                var msg=new Message("OrdersIn","tag","key"+k,bin);
                msg.putUserProperty("color","red");
                if(k==1)msg.setDelayTimeLevel(1);
                long sent=System.nanoTime();
                assert p.send(msg,source).getSendStatus()==SendStatus.SEND_OK;
                for(int retry=0;retry<=k;retry++){
                    var input=read(c,source,k);
                    if(k==1)assert System.nanoTime()-sent>=800000000L;
                    var m=journal(RocketOriginal.capture("test",input));
                    long position=k;
                    reject(()->RocketOriginal.project(source.getTopic(),dest,position+1,m,Instant.now()));
                    reject(()->RocketOriginal.project(source.getTopic(),dest,position,m,Instant.EPOCH));
                    var projected=RocketOriginal.project(source.getTopic(),dest,k,m,Instant.now());
                    assert p.send(projected,dest).getSendStatus()==SendStatus.SEND_OK;
                    var actual=read(c,dest,k+retry);
                    assert actual.getKeys().equals("key"+k) && actual.getTags().equals("tag") && actual.getUserProperty("color").equals("red");
                    assert Arrays.equals(actual.getBody(),bin) && actual.getQueueId()==1;
                }
                c.updateConsumeOffset(source,k+1);
                assert c.fetchConsumeOffset(source,false)==k+1;
            }
            System.out.println("PASS ROCKETMQ delayed visibility, queue order, keys, tags, properties and offset replay");
        }finally{c.shutdown();p.shutdown();}
    }
}
