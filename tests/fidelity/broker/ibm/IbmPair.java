import com.ibm.mq.*;
import static com.ibm.mq.constants.MQConstants.*;
import io.github.rivomesh.transport.ibmmq.IbmMqOriginal;
import java.time.Instant;
import java.util.*;
import java.nio.*;
import java.nio.charset.StandardCharsets;

class IbmPair extends BrokerPairs {
    static MQQueueManager connect(String port,String name)throws Exception{
        var env=new Hashtable<String,Object>();
        env.put(HOST_NAME_PROPERTY,"127.0.0.1");env.put(PORT_PROPERTY,Integer.valueOf(port));
        env.put(CHANNEL_PROPERTY,"DEV.APP.SVRCONN");env.put(USER_ID_PROPERTY,"app");
        env.put(PASSWORD_PROPERTY,System.getenv("MQ_APP_PASSWORD"));
        env.put(USE_MQCSP_AUTHENTICATION_PROPERTY,true);
        env.put(TRANSPORT_PROPERTY,TRANSPORT_MQSERIES_CLIENT);
        return new MQQueueManager(name,env);
    }
    static MQMessage get(MQQueue queue,MQGetMessageOptions options)throws Exception{
        var m=new MQMessage();queue.get(m,options);return m;
    }
    public static void main(String[] args)throws Exception{
        var a=connect(args[0],"FDSOURCE");var z=connect(args[1],"FDTARGET");
        try{
            String name="DEV.QUEUE.1";
            var src=a.accessQueue(name,MQOO_INPUT_AS_Q_DEF|MQOO_OUTPUT);
            var dest=z.accessQueue(name,MQOO_INPUT_AS_Q_DEF|MQOO_OUTPUT);
            var put=new MQPutMessageOptions();put.options=MQPMO_SYNCPOINT|MQPMO_NEW_MSG_ID;
            var opts=new MQGetMessageOptions();opts.options=MQGMO_SYNCPOINT|MQGMO_PROPERTIES_FORCE_MQRFH2|MQGMO_WAIT;
            opts.waitInterval=5000;
            var message=new MQMessage();
            message.format=MQFMT_RF_HEADER_2;message.characterSet=1208;message.encoding=MQENC_NORMAL;
            message.correlationId[1]=42;message.persistence=MQPER_PERSISTENT;message.expiry=1200;
            byte[] folder="<usr><tag>abc</tag></usr>   ".getBytes(StandardCharsets.US_ASCII);
            var wire=ByteBuffer.allocate(40+folder.length+bin.length).put(b("RFH ")).putInt(2).putInt(40+folder.length)
                    .putInt(MQENC_NORMAL).putInt(1208).put(b("        ")).putInt(0).putInt(1208)
                    .putInt(folder.length).put(folder).put(bin).array();
            message.write(wire);src.put(message,put);a.commit();
            for(int i=0;i<2;i++){
                var input=get(src,opts);
                assert input.backoutCount==i;
                reject(()->IbmMqOriginal.capture("test",name,input,opts.options|MQGMO_CONVERT,Instant.now()));
                var original=journal(IbmMqOriginal.capture("test",name,input,opts.options,Instant.now()));
                assert Arrays.equals(original.payload().bytes(),wire);
                reject(()->IbmMqOriginal.project(name,original,Instant.now().plusSeconds(130)));
                dest.put(IbmMqOriginal.project(name,original,Instant.now()),put);z.commit();
                var actual=get(dest,opts);
                assert actual.characterSet==1208 && actual.encoding==MQENC_NORMAL && actual.format.equals(MQFMT_RF_HEADER_2);
                assert Arrays.equals(actual.correlationId,message.correlationId):"correlation";
                assert !Arrays.equals(actual.messageId,input.messageId):"target identity";
                byte[] read=new byte[actual.getDataLength()];actual.readFully(read);
                assert Arrays.equals(read,wire);
                z.commit();
                if(i==0)a.backout();else a.commit();
            }
            src.close();dest.close();
            System.out.println("PASS IBM_MQ MQMD RFH2 CCSID correlation, no conversion, syncpoint backout");
        }finally{a.disconnect();z.disconnect();}
    }
}
