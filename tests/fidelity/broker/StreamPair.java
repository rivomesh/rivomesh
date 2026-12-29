import io.github.rivomesh.rabbitstream.internal.client.*;
import io.github.rivomesh.rabbitstream.internal.client.codec.SimpleCodec;
import io.github.rivomesh.cdc.RabbitStreamOriginal;
import java.util.concurrent.*;
import java.util.Arrays;
import java.time.Instant;

class StreamPair extends BrokerPairs {
    static Environment open(int port,boolean raw){
        var b=Environment.builder().host("127.0.0.1").port(port)
                .addressResolver(addr->new Address("127.0.0.1",port));
        if(raw)b.codec(new SimpleCodec());
        return b.build();
    }
    static void send(Producer p,Message m)throws Exception{
        var ok=new CompletableFuture<Boolean>();
        p.send(m,status->ok.complete(status.isConfirmed()));
        assert ok.get(10,TimeUnit.SECONDS);
    }
    record Row(long offset,long time,Message message){}
    static Row read(Environment env,long offset)throws Exception{
        var row=new CompletableFuture<Row>();
        try(var c=env.consumerBuilder().stream("orders").offset(OffsetSpecification.offset(offset))
                .messageHandler((ctx,m)->{if(ctx.offset()==offset)row.complete(new Row(ctx.offset(),ctx.timestamp(),m));}).build()){
            return row.get(10,TimeUnit.SECONDS);
        }
    }
    public static void main(String[] args)throws Exception{
        int port=Integer.parseInt(args[0]);
        try(var plain=open(port,false);var raw=open(port,true);var dest=open(Integer.parseInt(args[1]),true);var audit=open(Integer.parseInt(args[1]),false)){
            audit.streamCreator().stream("orders").create();plain.streamCreator().stream("orders").create();
            long end=System.currentTimeMillis()+120000;
            try(var p=plain.producerBuilder().stream("orders").build()){
                send(p,p.messageBuilder().properties().messageId("test").absoluteExpiryTime(end).messageBuilder()
                    .messageAnnotations().entry("x-origin","same").messageBuilder().applicationProperties().entry("value",42).messageBuilder().addData(bin).build());
            }
            try(var relay=dest.producerBuilder().stream("orders").build()){
                for(int i=0;i<2;i++){
                    var r=read(raw,0);
                    var original=journal(RabbitStreamOriginal.capture("test","orders",r.offset,r.time,r.message.getBodyAsBinary()));
                    reject(()->RabbitStreamOriginal.project("bad",0,original,Instant.now()));
                    reject(()->RabbitStreamOriginal.project("orders",0,original,Instant.ofEpochMilli(end)));
                    reject(()->RabbitStreamOriginal.project("orders",1,original,Instant.now()));
                    send(relay,relay.messageBuilder().addData(RabbitStreamOriginal.project("orders",0,original,Instant.now())).build());
                    var result=read(audit,i).message;
                    assert Arrays.equals(result.getBodyAsBinary(),bin);
                    assert result.getProperties().getMessageId().equals("test") && result.getProperties().getAbsoluteExpiryTime()==end;
                    assert result.getMessageAnnotations().get("x-origin").equals("same");
                    assert result.getApplicationProperties().get("value").equals(42);
                    assert Arrays.equals(read(dest,i).message.getBodyAsBinary(),original.payload().bytes());
                }
            }
        }
        System.out.println("PASS RABBITMQ_STREAM byte-for-byte sections, partition, expiry and replay");
    }
}
