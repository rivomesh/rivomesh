package io.github.rivomesh.cdc;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.*;

/** Reads Redis 7 replication bytes. Positions point at the first byte still required by PSYNC. */
final class RedisReplicationStream {
    record Cursor(String replicationId,long nextByte,int database){
        Cursor {
            if(!replicationId.matches("[0-9a-f]{40}")||nextByte<1||database<0)
                throw new IllegalArgumentException("REDIS_REPLICATION_CURSOR");
        }
    }
    record Command(int database,String name,List<byte[]> arguments){}
    record Commit(Cursor cursor,List<Command> commands){}
    private final InputStream input;
    private final String replicationId;
    private final int maxCommands;
    private long nextByte;
    private int database;
    private int remaining;

    RedisReplicationStream(InputStream input,Cursor start,int maxCommands){
        this.input=input;
        replicationId=start.replicationId();
        nextByte=start.nextByte();
        database=start.database();
        if(maxCommands<1)throw new IllegalArgumentException();
        this.maxCommands=maxCommands;
    }
    private static IOException invalid(){return new IOException("REDIS_REPLICATION_FRAME");}
    private int read()throws IOException{
        if(--remaining<0)throw invalid();
        int value=input.read();
        if(value<0)throw new EOFException();
        nextByte=Math.incrementExact(nextByte);
        return value;
    }
    private void require(int value)throws IOException{if(read()!=value)throw invalid();}
    private int length(int marker,int maximum)throws IOException{
        require(marker);
        int length=0,digits=0;
        for(int b=read();b!='\r';b=read()){
            if(b<'0'||b>'9'||++digits>9)throw invalid();
            length=length*10+b-'0';
            if(length>maximum)throw invalid();
        }
        if(digits==0)throw invalid();
        require('\n');
        return length;
    }
    private byte[] bulk()throws IOException{
        int size=length('$',4194304);
        if(size>remaining)throw invalid();
        byte[] bytes=input.readNBytes(size);
        if(bytes.length!=size)throw new EOFException();
        remaining-=size;
        nextByte=Math.addExact(nextByte,size);
        require('\r');
        require('\n');
        return bytes;
    }

    /** A caller must reconnect from the last durable cursor on any parsing or transport error. */
    @FunctionalInterface interface Heartbeat { void acknowledge()throws IOException; }
    Commit next()throws IOException{return next(()->{});}
    Commit next(Heartbeat heartbeat)throws IOException{
        remaining=8388608;
        var commands=new ArrayList<Command>();
        boolean multi=false;
        while(true){
            int argc=length('*',1024);
            if(argc==0)throw invalid();
            String name=new String(bulk(),StandardCharsets.US_ASCII).toUpperCase(Locale.ROOT);
            var args=new ArrayList<byte[]>();
            for(int i=1;i<argc;i++)args.add(bulk());
            switch(name){
                case "SELECT" -> {
                    if(argc!=2)throw invalid();
                    String db=new String(args.getFirst(),StandardCharsets.US_ASCII);
                    if(!db.matches("[0-9]{1,9}"))throw invalid();
                    database=Integer.parseInt(db);
                    continue;
                }
                case "PING" -> {
                    if(argc!=1||multi)throw invalid();
                    heartbeat.acknowledge();
                    remaining=8388608;
                    continue;
                }
                case "REPLCONF" -> {
                    if(multi||argc!=3||!"GETACK".equalsIgnoreCase(new String(args.getFirst(),StandardCharsets.US_ASCII))
                            ||!Arrays.equals(args.get(1),new byte[]{42}))throw invalid();
                    heartbeat.acknowledge();
                    continue;
                }
                case "MULTI" -> {if(argc!=1||multi)throw invalid();multi=true;continue;}
                case "EXEC" -> {if(argc!=1||!multi)throw invalid();multi=false;}
                case "HSET","HMSET","HDEL","SET","DEL","UNLINK","PEXPIREAT","PERSIST","RENAME","RENAMENX" -> {
                    boolean valid=switch(name){
                        case "HSET","HMSET" -> argc>=4&&argc%2==0;
                        case "HDEL" -> argc>=3;
                        case "SET" -> argc==3||argc==5&&"PXAT".equalsIgnoreCase(new String(args.get(2),StandardCharsets.US_ASCII));
                        case "PEXPIREAT","RENAME","RENAMENX" -> argc==3;
                        case "PERSIST" -> argc==2;
                        default -> argc>=2;
                    };
                    if(!valid||commands.size()>=maxCommands)throw invalid();
                    commands.add(new Command(database,name,List.copyOf(args)));
                }
                default -> throw new IOException("REDIS_REPLICATION_UNSUPPORTED_COMMAND");
            }
            if(!multi){
                if(commands.isEmpty())throw invalid();
                return new Commit(new Cursor(replicationId,nextByte,database),List.copyOf(commands));
            }
        }
    }
}
