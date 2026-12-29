import io.github.rivomesh.classic.internal.jms.*;
import io.github.rivomesh.transport.classic.ClassicOriginal;
import org.apache.activemq.ActiveMQConnectionFactory;
import java.util.Arrays;

class ClassicPair extends BrokerPairs {
    static Connection open(String port)throws Exception{
        var c=new ActiveMQConnectionFactory("tcp://127.0.0.1:"+port).createConnection();
        c.start();
        return c;
    }
    public static void main(String[] args)throws Exception{
        var from=open(args[0]);var to=open(args[1]);
        try{
            var source=from.createSession(true,Session.SESSION_TRANSACTED);
            var target=to.createSession(true,Session.SESSION_TRANSACTED);
            var queue=source.createQueue("orders");
            var writer=source.createProducer(queue);
            var reader=source.createConsumer(queue);
            var audit=to.createSession(false,Session.AUTO_ACKNOWLEDGE);
            var check=audit.createConsumer(audit.createQueue("orders"));
            reject(()->ClassicOriginal.capture("test","orders",source.createObjectMessage()));
            for(int index=0;index<2;index++){
                var bytes=source.createBytesMessage();bytes.writeBytes(bin);
                Message message=index==0?source.createTextMessage("中文\u0000"):bytes;
                message.setIntProperty("count",42);message.setBooleanProperty("flag",true);
                message.setJMSCorrelationID("id");
                writer.send(message,DeliveryMode.PERSISTENT,7,120000);
                source.commit();
                for(int attempt=0;attempt<2;attempt++){
                    var input=reader.receive(5000);
                    assert input.getJMSRedelivered()==(attempt==1);
                    var original=journal(ClassicOriginal.capture("test","orders",input));
                    reject(()->ClassicOriginal.send(target,"wrong",original));
                    var assigned=ClassicOriginal.send(target,"orders",original);
                    target.commit();
                    var actual=check.receive(5000);
                    assert actual.getJMSMessageID().equals(assigned) && !assigned.equals(original.cursor());
                    assert actual.getObjectProperty("count").equals(42) && actual.getObjectProperty("flag").equals(true);
                    assert actual.getJMSPriority()==7 && actual.getJMSCorrelationID().equals("id");
                    assert actual.getJMSExpiration()>0 && Math.abs(actual.getJMSExpiration()-input.getJMSExpiration())<=10;
                    if(index==0)assert ((TextMessage)actual).getText().equals("中文\u0000");
                    else{
                        var body=new byte[bin.length];
                        assert ((BytesMessage)actual).readBytes(body)==bin.length && Arrays.equals(body,bin);
                    }
                    if(attempt==0)source.rollback();else source.commit();
                }
            }
            System.out.println("PASS ACTIVEMQ_CLASSIC JMS text, bytes, properties, expiry and transactional replay");
        }finally{from.close();to.close();}
    }
}
