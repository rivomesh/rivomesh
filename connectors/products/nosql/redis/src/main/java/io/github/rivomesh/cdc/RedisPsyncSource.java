package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ReplicationProfile;
import io.github.rivomesh.api.SourcePosition;
import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.*;
import javax.net.ssl.*;
import static io.github.rivomesh.cdc.RedisReplicationStream.*;

/** Dedicated standalone Redis, bounded dedicated database. PSYNC is instance-wide. */
final class RedisPsyncSource implements JournalBoundSource, ReplicationProfile.BoundCapture {
    static final String ROUTE="REDIS_PSYNC_V1";
    private final RedisKeyValueSource base;
    private final RedisKeyValueSource.Settings settings;
    private final URI endpoint;
    private final TableSchema table;
    private final int limit;
    private final int database;
    private final boolean hashes;
    private final Path directory;
    private final String binding;
    private String generation;
    private SourcePosition baseline;

    RedisPsyncSource(RedisKeyValueSource.Settings settings,int limit)throws Exception{
        this.settings=settings;
        this.limit=limit;
        endpoint=RedisKeyValueSource.address(settings.endpoint());
        String prefix="rivomesh.psync."+settings.clusterId()+".";
        database=endpoint.getPath().isEmpty()?0:Integer.parseInt(endpoint.getPath().substring(1));
        hashes=switch(System.getProperty(prefix+"type","string")){
            case "string" -> false;
            case "hash" -> true;
            default -> throw new IllegalArgumentException("REDIS_PSYNC_TYPE");
        };
        String path=System.getProperty(prefix+"directory","");
        if(!settings.endpoint().equals(System.getProperty(prefix+"endpoint"))||path.isBlank()
            ||!"rediss".equals(endpoint.getScheme())&&!"127.0.0.1".equals(endpoint.getHost()))
            throw new IllegalArgumentException("REDIS_PSYNC_DEDICATED_ENDPOINT_REQUIRED");
        directory=Path.of(path).toRealPath();
        if(!Files.isDirectory(directory)||!PosixFilePermissions.toString(Files.getPosixFilePermissions(directory)).equals("rwx------"))
            throw new IllegalArgumentException("REDIS_PSYNC_PRIVATE_DIRECTORY_REQUIRED");
        base=new RedisKeyValueSource(settings);
        table=base.discover().getFirst();
        if(hashes){
            table.name="redis_hashes";
            table.id=TableSchema.identity(settings.clusterId(),Integer.toString(database),table.name);
            table.validate();
        }
        binding=Codec.sha256(Codec.encode(List.of(table.id,settings.endpoint())));
    }
    public void bindGeneration(String id){generation=Objects.requireNonNull(id);}
    public String type(){return base.type();}
    public String captureRouteId(){return ROUTE;}
    public List<TableSchema> discover(){return List.of(table);}
    public void requireSeparateDatabase(String d,String url,String user,String password){}
    public void close(){base.close();}

    private static IOException gap(){return new IOException("REDIS_PSYNC_HISTORY_OR_IDENTITY_GAP");}
    private static String line(InputStream in)throws IOException{
        StringBuilder b=new StringBuilder();
        while(b.length()<256){
            int c=in.read();
            if(c<0)throw new EOFException();
            if(c=='\r'){
                if(in.read()!='\n')throw gap();
                return b.toString();
            }
            if(c!='\n'||!b.isEmpty())b.append((char)c);
        }
        throw gap();
    }
    private static void send(OutputStream output,String... args)throws IOException{
        var buf=new ByteArrayOutputStream();
        buf.writeBytes(("*"+args.length+"\r\n").getBytes(StandardCharsets.US_ASCII));
        for(var arg:args){
            byte[] bytes=arg.getBytes(StandardCharsets.UTF_8);
            buf.writeBytes(("$"+bytes.length+"\r\n").getBytes(StandardCharsets.US_ASCII));
            buf.writeBytes(bytes);
            buf.write(13);
            buf.write(10);
        }
        buf.writeTo(output);
        output.flush();
    }
    private Socket connect()throws IOException{
        Socket s="rediss".equals(endpoint.getScheme())?SSLSocketFactory.getDefault().createSocket():new Socket();
        try{
            s.connect(new InetSocketAddress(endpoint.getHost(),endpoint.getPort()<0?6379:endpoint.getPort()),5000);
            s.setSoTimeout(30000);
            if(s instanceof SSLSocket tls){
                var params=tls.getSSLParameters();
                params.setEndpointIdentificationAlgorithm("HTTPS");
                tls.setSSLParameters(params);
                tls.startHandshake();
            }
            if(settings.password()!=null&&!settings.password().isEmpty()){
                send(s.getOutputStream(),"AUTH",settings.username()==null||settings.username().isBlank()?"default":settings.username(),settings.password());
                if(!"+OK".equals(line(s.getInputStream())))throw new IOException("REDIS_PSYNC_AUTH_FAILED");
            }else if(settings.username()!=null&&!settings.username().isBlank())throw new IOException("REDIS_PSYNC_AUTH_REQUIRED");
            return s;
        }catch(Exception e){s.close();throw e;}
    }
    private record Value(String data,Long expires){}
    private record State(Cursor cursor,TreeMap<String,Value> values,String session){}
    private static String encode(byte[] bytes){return Base64.getEncoder().encodeToString(bytes);}
    private static List<Cell> image(String key,Value value){
        return value==null?null:List.of(Cell.value(key),Cell.value(value.data),Cell.value(Objects.toString(value.expires,null)));
    }
    private SourcePosition at(Cursor c,String file,String session){
        return new SourcePosition(1,type(),settings.clusterId(),Map.of("protocol",ROUTE,"binding",binding,
                "replid",c.replicationId(),"next",""+c.nextByte(),"state",file,"session",session));
    }
    private Cursor cursor(SourcePosition p){
        var map=p.getPayload();
        if(!ROUTE.equals(map.get("protocol"))||!binding.equals(map.get("binding")))
            throw new IllegalStateException("CAPTURE_ROUTE_CHANGED");
        var c=new Cursor(map.get("replid"),Long.parseLong(map.get("next")),0);
        if(!map.get("state").matches("[0-9a-f]{64}")||!map.get("session").matches("[0-9a-f-]{36}")
                ||!at(c,map.get("state"),map.get("session")).equals(p))throw new IllegalStateException("REDIS_PSYNC_POSITION");
        return c;
    }
    public void validateCheckpoint(SourcePosition p){cursor(p);}
    private Path file(SourcePosition p){
        cursor(p);
        return directory.resolve(p.getPayload().get("state")+".json");
    }
    private SourcePosition save(State state)throws IOException{
        long bytes=0;
        for(var entry:state.values.entrySet()){
            int size=Base64.getDecoder().decode(entry.getKey()).length+Base64.getDecoder().decode(entry.getValue().data).length;
            bytes+=size;
            if(size>1048576||bytes>4194304||state.values.size()>10000)throw new IOException("REDIS_PSYNC_STATE_LIMIT");
        }
        byte[] data=Codec.JSON.writeValueAsBytes(state);
        var p=at(state.cursor,Codec.sha256(data),state.session);
        Path temp=Files.createTempFile(directory,"psync-",".tmp");
        try{
            try(var stream=new FileOutputStream(temp.toFile())){
                stream.write(data);
                stream.getFD().sync();
            }
            Files.move(temp,file(p),StandardCopyOption.ATOMIC_MOVE);
            try(var channel=java.nio.channels.FileChannel.open(directory,StandardOpenOption.READ)){channel.force(true);}
            return p;
        }finally{Files.deleteIfExists(temp);}
    }
    private State load(SourcePosition p)throws IOException{
        var path=file(p);
        if(!Files.isRegularFile(path,LinkOption.NOFOLLOW_LINKS)||Files.size(path)>8388608)throw gap();
        byte[] bytes=Files.readAllBytes(path);
        if(!Codec.sha256(bytes).equals(p.getPayload().get("state")))throw gap();
        var state=Codec.JSON.readValue(bytes,State.class);
        if(!at(state.cursor,Codec.sha256(bytes),state.session).equals(p))throw gap();
        return state;
    }
    public synchronized SourcePosition position()throws Exception{
        if(baseline!=null)return baseline;
        try(var s=connect()){
            var in=new BufferedInputStream(s.getInputStream());
            send(s.getOutputStream(),"PSYNC","?","-1");
            String[] header=line(in).split(" ");
            if(header.length!=3||!header[0].equals("+FULLRESYNC"))throw gap();
            var start=new Cursor(header[1],Math.incrementExact(Long.parseLong(header[2])),0);
            if(!start.replicationId().equals(base.replicationId()))throw gap();
            String bulk=line(in);
            if(!bulk.matches("[$][0-9]{1,7}"))throw gap();
            int length=Integer.parseInt(bulk.substring(1));
            if(length>8388608)throw gap();
            byte[] dump=in.readNBytes(length);
            if(dump.length!=length)throw gap();
            var values=new TreeMap<String,Value>();
            for(var row:RedisStringRdb.read(dump,hashes)){
                if(row.database()!=database||values.put(encode(row.key()),new Value(encode(row.value()),row.expiresAt()))!=null)throw gap();
            }
            baseline=save(new State(start,values,UUID.randomUUID().toString()));
            return baseline;
        }
    }
    public Snapshot snapshot(TableSchema t)throws Exception{
        if(!table.id.equals(t.id))throw gap();
        var start=position();
        var data=load(start).values.entrySet().iterator();
        return new Snapshot(){
            public SourcePosition baseline(){return start;}
            public List<List<Cell>> next(int count){
                var rows=new ArrayList<List<Cell>>();
                while(rows.size()<count&&data.hasNext()){
                    var e=data.next();
                    rows.add(image(e.getKey(),e.getValue()));
                }
                return rows;
            }
            public void close(){}
        };
    }
    public boolean covers(SourcePosition a,SourcePosition b){
        var left=cursor(a);
        var right=cursor(b);
        return left.replicationId().equals(right.replicationId())&&left.nextByte()>=right.nextByte();
    }
    public boolean includes(SourcePosition p,String id){
        var c=cursor(p);
        String prefix=c.replicationId()+"/";
        return id.startsWith(prefix)&&Long.parseLong(id.substring(prefix.length()).split("/")[0])<=c.nextByte();
    }
    public void checkTopology(SourcePosition p,List<SourcePosition> deps)throws Exception{
        base.checkTopology(null,List.of());
        if(p==null)return;
        if(!cursor(p).replicationId().equals(base.replicationId()))throw gap();
        for(var dep:deps)if(!covers(p,dep))throw gap();
    }
    public void validateFailover(SourcePosition p,List<SourcePosition> deps)throws Exception{checkTopology(p,deps);}
    private static long expiry(byte[] bytes)throws IOException{
        String raw=new String(bytes,StandardCharsets.US_ASCII);
        if(!raw.matches("[0-9]{1,18}"))throw gap();
        return Long.parseLong(raw);
    }
    private Value mutateHash(String name,List<byte[]> args,Value before)throws IOException{
        if(!hashes)throw gap();
        var fields=new TreeMap<String,String>();
        if(before!=null){
            var json=Codec.JSON.readTree(Base64.getDecoder().decode(before.data));
            if(!json.isObject())throw gap();
            json.fields().forEachRemaining(e->fields.put(e.getKey(),e.getValue().textValue()));
        }
        for(int i=1;i<args.size();i++){
            String field=encode(args.get(i));
            if(name.equals("HDEL"))fields.remove(field);
            else fields.put(field,encode(args.get(++i)));
        }
        if(fields.size()>10000)throw gap();
        return fields.isEmpty()?null:new Value(encode(Codec.JSON.writeValueAsBytes(fields)),before==null?null:before.expires);
    }
    private List<Change> apply(State state,Commit commit)throws Exception{
        var changes=new ArrayList<Change>();
        long imageBytes=0;
        for(var command:commit.commands()){
            if(command.database()!=database)throw new IOException("REDIS_PSYNC_FOREIGN_DATABASE");
            var args=command.arguments();
            boolean rename=command.name().equals("RENAME")||command.name().equals("RENAMENX");
            Value moved=rename?state.values.get(encode(args.getFirst())):null;
            if(rename){
                if(moved==null)throw gap();
                if(Arrays.equals(args.get(0),args.get(1)))continue;
            }
            int keys=rename?2:Set.of("DEL","UNLINK").contains(command.name())?args.size():1;
            for(int i=0;i<keys;i++){
                String key=encode(args.get(i));
                var before=state.values.get(key);
                Value after=switch(command.name()){
                    case "DEL","UNLINK" -> null;
                    case "RENAME","RENAMENX" -> i==0?null:moved;
                    case "HSET","HMSET","HDEL" -> mutateHash(command.name(),args,before);
                    case "SET" -> {
                        if(hashes)throw gap();
                        yield new Value(encode(args.get(1)),args.size()==4?expiry(args.get(3)):null);
                    }
                    case "PEXPIREAT" -> new Value(Objects.requireNonNull(before).data,expiry(args.get(1)));
                    case "PERSIST" -> new Value(Objects.requireNonNull(before).data,null);
                    default -> throw gap();
                };
                if(before==null&&after==null)continue;
                if(hashes){
                    imageBytes+=key.length()+(before==null?0:before.data.length())+(after==null?0:after.data.length());
                    if(imageBytes>8388608)throw new IOException("REDIS_PSYNC_TRANSACTION_LIMIT");
                }
                if(changes.size()>=limit)throw new IOException("REDIS_PSYNC_TRANSACTION_LIMIT");
                if(after==null)state.values.remove(key);
                else state.values.put(key,after);
                var change=new Change();
                change.tableId=table.id;
                change.schemaVersion=table.version;
                change.operation=before==null?Change.Operation.INSERT:after==null?Change.Operation.DELETE:Change.Operation.UPDATE;
                change.before=image(key,before);
                change.after=image(key,after);
                changes.add(change);
            }
        }
        return changes;
    }
    public Stream stream(SourcePosition start,Receiver receiver)throws Exception{
        var state=load(start);
        var s=connect();
        try{
            send(s.getOutputStream(),"PSYNC",state.cursor.replicationId(),""+state.cursor.nextByte());
            var in=new BufferedInputStream(s.getInputStream());
            if(!"+CONTINUE".equals(line(in))||!state.cursor.replicationId().equals(base.replicationId()))throw gap();
            var reader=new RedisReplicationStream(in,state.cursor,limit);
            class Worker implements Stream {
                long durable=state.cursor.nextByte()-1;
                void acknowledge()throws IOException{send(s.getOutputStream(),"REPLCONF","ACK",""+durable);}
                volatile Exception failure;
                volatile boolean stopped;
                final Thread thread=Thread.ofPlatform().daemon().name("redis-psync").unstarted(this::run);
                void run(){
                    try(s){
                        var previous=start;
                        while(!stopped){
                            var commit=reader.next(this::acknowledge);
                            var changes=apply(state,commit);
                            if(changes.isEmpty())continue;
                            var tx=new SourceTransaction();
                            tx.streamGeneration=Objects.requireNonNullElse(generation,state.session);
                            tx.id=commit.cursor().replicationId()+"/"+commit.cursor().nextByte();
                            tx.changes.addAll(changes);
                            for(int i=0;i<changes.size();i++)changes.get(i).eventId=tx.id+"/"+i;
                            tx.position=save(new State(commit.cursor(),state.values,state.session));
                            tx.validate();
                            if(stopped)return;
                            receiver.committed(tx);
                            // Preserve the baseline for the concurrently running scan.
                            if(!previous.equals(baseline))Files.deleteIfExists(file(previous));
                            previous=tx.position;
                            durable=commit.cursor().nextByte()-1;
                            acknowledge();
                        }
                    }catch(Exception e){if(!stopped)failure=e;}
                }
                public void check()throws Exception{if(failure!=null)throw failure;}
                public void close()throws Exception{
                    stopped=true;
                    receiver.cancelled();
                    s.close();
                    thread.join(10000);
                    if(thread.isAlive())throw gap();
                }
            }
            var worker=new Worker();
            worker.thread.start();
            return worker;
        }catch(Exception e){s.close();throw e;}
    }
}
