package io.github.rivomesh.cdc;

import io.github.rivomesh.api.NativeMessage;
import io.github.rivomesh.api.NativeMessage.*;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.Protocol.Command;
import java.util.*;
import java.nio.charset.StandardCharsets;

/** RESP2 stream entries are lists, never maps. Preserve duplicates and binary names. */
public final class RedisStreamOriginal {
    private RedisStreamOriginal() {}
    private static Delivery group(String stream) {
        return new Delivery(Contract.NATIVE,"redis-stream:"+stream,"entry","XACK_AFTER_TARGET","EXPLICIT_ID",null);
    }
    private static void require(boolean ok) {
        if(!ok)throw new IllegalArgumentException("REDIS_STREAM_ORIGINAL_INVALID");
    }
    private static byte[] bytes(String text){return text.getBytes(StandardCharsets.UTF_8);}
    public static NativeMessage capture(String instance,String stream,String id,List<byte[]> fields){
        require(!stream.isBlank() && id.matches("[0-9]+-[0-9]+") && !fields.isEmpty() && fields.size()%2==0);
        var pairs=new ArrayList<Attribute>();
        for(int i=0;i<fields.size();i+=2)
            pairs.add(new Attribute(Octets.of(fields.get(i)).base64(),"binary-pair",Octets.of(fields.get(i+1))));
        return new NativeMessage(1,instance,id,Octets.of(bytes(stream)),Octets.of(new byte[0]),List.of(),pairs,
                null,null,null,group(stream));
    }
    /** Caller performs the configured durability barrier before acknowledging the source.
     * A trimmed ID or conflicting entry must never be retried with an auto-generated ID. */
    public static Receipt append(Jedis db,String stream,NativeMessage message){
        var fields=new ArrayList<byte[]>();
        for(var pair:message.properties()){
            require(pair.value()!=null);
            fields.add(Base64.getDecoder().decode(pair.name()));
            fields.add(pair.value().bytes());
        }
        require(capture(message.sourceId(),stream,message.cursor(),fields).equals(message));
        var key=bytes(stream);
        var id=bytes(message.cursor());
        var args=new ArrayList<byte[]>(List.of(key,id));
        args.addAll(fields);
        String status;
        try {
            var assigned=(byte[])db.sendCommand(Command.XADD,args.toArray(byte[][]::new));
            require(Arrays.equals(id,assigned));
            status="XADD";
        } catch(redis.clients.jedis.exceptions.JedisDataException conflict){
            var existing=(List<?>)db.sendCommand(Command.XRANGE,key,id,id);
            if(existing.size()!=1)throw conflict;
            var row=(List<?>)existing.getFirst();
            var saved=(List<?>)row.get(1);
            require(Arrays.equals(id,(byte[])row.getFirst()) && saved.size()==fields.size());
            for(int i=0;i<fields.size();i++)require(Arrays.equals(fields.get(i),(byte[])saved.get(i)));
            status="EXISTING_IDENTICAL";
        }
        return new Receipt(message.sourceId(),message.cursor(),stream+"/"+message.cursor(),status);
    }
}
