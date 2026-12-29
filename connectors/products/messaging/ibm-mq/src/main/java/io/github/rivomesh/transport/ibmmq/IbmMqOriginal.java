package io.github.rivomesh.transport.ibmmq;

import com.ibm.mq.MQMessage;
import io.github.rivomesh.api.NativeMessage;
import io.github.rivomesh.api.NativeMessage.*;
import java.io.*;
import java.time.Instant;
import java.util.*;
import static com.ibm.mq.constants.MQConstants.*;

/** Application MQMD fields plus the entire RFH2/data area. Queue-manager context is newly assigned. */
public final class IbmMqOriginal {
    private IbmMqOriginal(){}
    private static void require(boolean ok){
        if(!ok)throw new IllegalArgumentException("IBM_MQ_ORIGINAL_UNREPRESENTABLE");
    }
    private static Delivery delivery(String queue){
        return new Delivery(Contract.NATIVE,"mq:"+queue,"syncpoint","COMMIT_AFTER_TARGET","AT_LEAST_ONCE",null);
    }
    public static NativeMessage capture(String instance,String queue,MQMessage msg,int getOptions,Instant received)throws IOException{
        require(!queue.isBlank() && (getOptions&MQGMO_CONVERT)==0 && (getOptions&MQGMO_SYNCPOINT)!=0
                && msg.getDataOffset()==0 && msg.messageFlags==0 && msg.messageType==MQMT_DATAGRAM
                && msg.report==MQRO_NONE && msg.feedback==MQFB_NONE && msg.characterSet>0);
        byte[] data=new byte[msg.getDataLength()];
        msg.readFully(data);msg.seek(0);
        var bytes=new ByteArrayOutputStream();
        var md=new DataOutputStream(bytes);
        md.writeInt(msg.characterSet);md.writeInt(msg.encoding);md.writeUTF(msg.format);
        md.writeInt(msg.priority);md.writeInt(msg.persistence);
        md.writeUTF(msg.replyToQueueName);md.writeUTF(msg.replyToQueueManagerName);
        var props=List.of(new Attribute("application","mqmd-v1",Octets.of(bytes.toByteArray())));
        return new NativeMessage(1,instance,HexFormat.of().formatHex(msg.messageId),Octets.of(msg.correlationId),
                Octets.of(data),List.of(),props,null,msg.putDateTime.toInstant().toString(),
                msg.expiry==MQEI_UNLIMITED?null:received.plusMillis(msg.expiry*100L).toString(),delivery(queue));
    }
    public static MQMessage project(String queue,NativeMessage m,Instant now)throws IOException{
        require(!queue.isBlank() && delivery(queue).equals(m.delivery()) && m.key()!=null && m.key().bytes().length==24
                && !m.tombstone() && m.headers().isEmpty() && m.schemaRef()==null && m.properties().size()==1);
        var a=m.properties().getFirst();
        require(a.name().equals("application") && a.nativeType().equals("mqmd-v1") && a.value()!=null);
        var md=new DataInputStream(new ByteArrayInputStream(a.value().bytes()));
        var out=new MQMessage();
        out.characterSet=md.readInt();out.encoding=md.readInt();out.format=md.readUTF();
        out.priority=md.readInt();out.persistence=md.readInt();
        out.replyToQueueName=md.readUTF();out.replyToQueueManagerName=md.readUTF();
        require(md.available()==0 && out.characterSet>0);
        out.correlationId=m.key().bytes();
        if(m.expiresAt()!=null){
            long ticks=java.time.Duration.between(now,Instant.parse(m.expiresAt())).toMillis()/100;
            require(ticks>0 && ticks<=Integer.MAX_VALUE);
            out.expiry=(int)ticks;
        }
        out.write(m.payload().bytes());
        return out;
    }
}
