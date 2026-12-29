package io.github.rivomesh.cdc;

import com.rabbitmq.stream.*;
import com.rabbitmq.stream.codec.QpidProtonCodec;
import io.netty.buffer.Unpooled;
import io.github.rivomesh.api.NativeMessage;
import io.github.rivomesh.api.NativeMessage.*;
import java.time.Instant;
import java.util.List;

/** Both relay endpoints use SimpleCodec. The original AMQP 1.0 sections stay byte-for-byte intact. */
public final class RabbitStreamOriginal {
    private RabbitStreamOriginal(){}
    private static void require(boolean ok){
        if(!ok)throw new IllegalArgumentException("RABBIT_STREAM_ORIGINAL_INVALID");
    }
    public static NativeMessage capture(String instance,String partition,long offset,long chunkTime,byte[] frame){
        require(!partition.isBlank() && offset>=0 && chunkTime>0 && frame.length>0);
        var buffer=Unpooled.wrappedBuffer(frame);
        try{
            var decoded=new QpidProtonCodec().decode(buffer,frame.length);
            long expiry=decoded.getProperties()==null?0:decoded.getProperties().getAbsoluteExpiryTime();
            var delivery=new Delivery(Contract.NATIVE,"rabbit-stream:"+partition,"record",
                    "OFFSET_AFTER_CONFIRM","AT_LEAST_ONCE",null);
            return new NativeMessage(1,instance,Long.toString(offset),null,Octets.of(frame),List.of(),List.of(),
                    null,Instant.ofEpochMilli(chunkTime).toString(),expiry>0?Instant.ofEpochMilli(expiry).toString():null,delivery);
        }finally{buffer.release();}
    }
    public static byte[] project(String partition,long expectedSourceOffset,NativeMessage m,Instant now){
        require(Long.toString(expectedSourceOffset).equals(m.cursor()) && !m.tombstone() && m.eventTime()!=null && !m.expiredAt(now));
        byte[] frame=m.payload().bytes();
        require(capture(m.sourceId(),partition,Long.parseLong(m.cursor()),Instant.parse(m.eventTime()).toEpochMilli(),frame).equals(m));
        return frame;
    }
}
