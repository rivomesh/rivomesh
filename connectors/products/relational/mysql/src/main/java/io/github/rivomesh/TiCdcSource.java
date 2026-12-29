package io.github.rivomesh;
import io.github.rivomesh.api.NativeSnapshotProvider.SourceSettings;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.*;
import java.sql.*;
import java.util.*;
import static io.github.rivomesh.MysqlTableRows.quote;
import io.github.rivomesh.api.CaptureProvider;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import java.time.Duration;
import java.util.stream.Collectors;

final class TiCdcSource implements JournalBoundSource, io.github.rivomesh.api.ReplicationProfile.BoundCapture {
    public String captureRouteId(){return "TICDC_OPEN_V1";}
    private final MysqlCatalogSnapshot base;
    private final SourceSettings settings;
    private final TableSchema table;
    private final String qualified, schema, origin, topic, binding;
    private final String topicId;
    private final Properties config=new Properties();
    private final List<TopicPartition> parts;
    private final int limit;
    private String generation;

    TiCdcSource(MysqlCatalogSnapshot b,CaptureProvider.Context ctx)throws Exception {
        base=b;
        settings=ctx.settings();
        limit=ctx.maxRows();
        var tables=b.discover();
        if(tables.size()!=1)throw gap();
        var t=table=tables.getFirst();
        origin=b.position().getPayload().get("identity");
        qualified=quote(t.database)+"."+quote(t.name);
        schema=Codec.sha256(Codec.encode(t));
        if(t.primaryKey.isEmpty())throw gap();
        for(var c:t.columns){
            String kind=t.properties.get("mysql.type."+c.name);
            if(kind==null||!(Set.of("tinyint","smallint","mediumint","int","bigint").contains(kind)&&!c.sourceType.toLowerCase(Locale.ROOT).contains("unsigned")
                    ||kind.equals("bigint") && c.type==TableSchema.Type.UINT64
                    ||kind.equals("bit") && c.sourceType.equals("bit(3)")
                    ||kind.equals("varbinary") && c.sourceType.equals("varbinary(8)")
                    ||kind.equals("datetime") && c.sourceType.equals("datetime(6)")
                    ||kind.equals("varchar")&&"utf8mb4".equals(c.charset))||c.generationExpression!=null&&!c.generationExpression.isBlank())
                throw new IllegalArgumentException("TICDC_COLUMN_UNSUPPORTED");
        }
        String key="rivomesh.ticdc."+settings.clusterId()+".";
        topic=System.getProperty(key+"topic","");
        String epoch=System.getProperty(key+"epoch","");
        String brokers=System.getProperty(key+"brokers","");
        if(!topic.matches("[a-zA-Z0-9_-][a-zA-Z0-9_.-]*")||epoch.isBlank()||brokers.isBlank())
            throw new IllegalArgumentException("TICDC_BINDING_REQUIRED");
        config.put("bootstrap.servers",brokers);
        config.put("security.protocol",System.getProperty(key+"security","SSL"));
        config.put("default.api.timeout.ms",10000);
        config.put("request.timeout.ms",8000);
        try(var admin=Admin.create(config)){
            var desc=admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic);
            parts=desc.partitions().stream().map(p->new TopicPartition(topic,p.partition()))
                .sorted(Comparator.comparingInt(TopicPartition::partition)).toList();
            if(parts.isEmpty()||desc.topicId().equals(org.apache.kafka.common.Uuid.ZERO_UUID))throw gap();
            topicId=desc.topicId().toString();
            binding=Codec.sha256(Codec.encode(List.of(origin,schema,epoch,admin.describeCluster().clusterId().get(),
                    topic,topicId,parts.size())));
        }
        config.put("enable.auto.commit",false);
        config.put("allow.auto.create.topics",false);
        config.put("auto.offset.reset","none");
    }
    private static IllegalStateException gap(){return new IllegalStateException("TICDC_BOUNDARY");}
    public void bindGeneration(String g){generation=Objects.requireNonNull(g);}
    public String type(){return base.type();}
    public List<TableSchema> discover(){return List.of(table);}
    public SnapshotStructure projectedSnapshotStructure(){return base.projectedSnapshotStructure();}
    public void requireSeparateDatabase(String d,String url,String u,String p){base.requireSeparateDatabase(d,url,u,p);}
    private void verifyTopic(Admin admin)throws Exception{
        var desc=admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic);
        if(!topicId.equals(desc.topicId().toString())||desc.partitions().size()!=parts.size())throw gap();
        var resource=new org.apache.kafka.common.config.ConfigResource(
            org.apache.kafka.common.config.ConfigResource.Type.TOPIC,topic);
        var policy=admin.describeConfigs(List.of(resource)).all().get().get(resource).get("cleanup.policy");
        if(policy==null||!"delete".equals(policy.value()))throw gap();
    }
    private KafkaConsumer<byte[],byte[]> consumer(){
        var c=new KafkaConsumer<>(config,new ByteArrayDeserializer(),new ByteArrayDeserializer());
        c.assign(parts);
        return c;
    }
    private SourcePosition at(long ts,long[] offsets){
        if(ts<=0||offsets.length!=parts.size()||Arrays.stream(offsets).anyMatch(x->x<0))throw gap();
        return new SourcePosition(1,type(),settings.clusterId(),Map.of("protocol",captureRouteId(),"binding",binding,
            "ts",""+ts,"offsets",Arrays.stream(offsets).mapToObj(Long::toString).collect(Collectors.joining(","))));
    }
    private long[] offsets(SourcePosition p){
        return Arrays.stream(p.getPayload().get("offsets").split(",")).mapToLong(Long::parseLong).toArray();
    }
    private long ts(SourcePosition p){
        if(!binding.equals(p.getPayload().get("binding")))throw gap();
        long n=Long.parseLong(p.getPayload().get("ts"));
        if(!at(n,offsets(p)).equals(p))throw gap();
        return n;
    }
    public void validateCheckpoint(SourcePosition p){ts(p);}
    public boolean covers(SourcePosition p,SourcePosition q){return ts(p)>=ts(q);}
    public boolean includes(SourcePosition p,String id){
        return id.startsWith(binding+"/")&&ts(p)>=Long.parseLong(id.split("/")[1]);
    }
    public void validateFailover(SourcePosition p,List<SourcePosition> deps)throws Exception{checkTopology(p,deps);}
    public void checkTopology(SourcePosition p,List<SourcePosition> deps)throws Exception{
        var head=position();
        try(var c=consumer()){
            var first=c.beginningOffsets(parts);
            var all=new ArrayList<>(deps);
            if(p!=null)all.add(p);
            for(var a:all){
                if(!covers(head,a))throw gap();
                var start=offsets(a);
                var end=offsets(head);
                for(var part:parts){
                    int i=part.partition();
                    if(start[i]<first.get(part)||start[i]>end[i])throw gap();
                }
            }
        }
    }
    public SourcePosition position()throws Exception{return read(null);}
    private SourcePosition read(List<List<Cell>> rows)throws Exception{
        var t=table;
        long[] start;
        try(var c=consumer();var admin=Admin.create(config)){
            verifyTopic(admin);
            var ends=c.endOffsets(parts);
            start=parts.stream().mapToLong(ends::get).toArray();
        }
        if(!origin.equals(base.position().getPayload().get("identity")))throw gap();
        try(var db=MysqlCatalogSnapshot.open(settings.login());var q=db.createStatement()){
            q.setQueryTimeout(20);
            db.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            db.setAutoCommit(false);
            if(!schema.equals(Codec.sha256(Codec.encode(base.describe(db,t.database,t.name)))))throw gap();
            if(rows==null){
                try(var r=q.executeQuery("SELECT 1 FROM "+qualified+" LIMIT 1")){r.next();}
            }else
            try(var r=q.executeQuery("SELECT "+MysqlTableRows.readColumns(t)+" FROM "+qualified+" ORDER BY "+String.join(",",t.primaryKey.stream().map(MysqlTableRows::quote).toList())+" LIMIT 10001")){
                while(r.next()){
                    if(rows.size()==10000)throw new IllegalStateException("TICDC_SNAPSHOT_LIMIT");
                    var row=new ArrayList<Cell>();
                    for(int i=0;i<t.columns.size();i++)row.add(MysqlTableRows.jdbc(t,i,r,i+1));
                    rows.add(row);
                }
            }
            try(var r=q.executeQuery("SELECT @@tidb_current_ts")){
                if(!r.next())throw gap();
                return at(r.getLong(1),start);
            }
        }
    }
    public Snapshot snapshot(TableSchema t)throws Exception{
        if(!schema.equals(Codec.sha256(Codec.encode(t))))throw gap();
        var rows=new ArrayList<List<Cell>>();
        var start=read(rows);
        return new Snapshot(){
            int index;
            public SourcePosition baseline(){return start;}
            public List<List<Cell>> next(int count){int i=index;index=Math.min(rows.size(),i+count);return rows.subList(i,index);}
            public void close(){}
        };
    }
    public void close(){base.close();}
    public Stream stream(SourcePosition p,Receiver receiver)throws Exception{
        checkTopology(p,List.of());
        var reader=new Reader(p,receiver);
        reader.worker.start();
        return reader;
    }
    private final class Reader implements Stream {
        final Receiver receiver;
        final long[] next;
        final PartitionCommitBuffer<Change> buffer;
        final Thread worker=Thread.ofPlatform().daemon().name("ticdc-reader").unstarted(this::run);
        volatile boolean stop;
        volatile Exception failure;
        Reader(SourcePosition p,Receiver r){
            receiver=r;
            next=offsets(p);
            buffer=new PartitionCommitBuffer<>(ts(p),next,limit,10000);
        }
        public void check()throws Exception{if(failure!=null)throw failure;}
        public void close()throws Exception{
            stop=true;
            receiver.cancelled();
            worker.join(15000);
            if(worker.isAlive())throw gap();
        }
        void run(){
            try(var c=consumer();var admin=Admin.create(config)){
                for(var part:parts)c.seek(part,next[part.partition()]);
                long progress=System.nanoTime();
                long last=0;
                while(!stop){
                    var records=c.poll(Duration.ofMillis(300));
                    if(!records.isEmpty())verifyTopic(admin);
                    for(var record:records){
                        if(stop)return;
                        buffer.accept(record.partition(),record.offset(),TiOpenProtocol.decode(table,record.key(),record.value()));
                        drain();
                    }
                    long watermark=buffer.watermark();
                    if(watermark>last){
                        last=watermark;
                        progress=System.nanoTime();
                    }else if(System.nanoTime()-progress>Duration.ofMinutes(2).toNanos()){
                        throw new IllegalStateException("TICDC_WATERMARK_STALLED");
                    }
                }
            }catch(Exception ex){failure=ex;}
        }
        void drain()throws Exception{
            while(!stop){
                var batch=buffer.poll();
                if(batch==null)return;
                long commit=batch.position();
                var tx=new SourceTransaction();
                tx.position=at(commit,batch.resume());
                tx.id=binding+"/"+commit;
                tx.streamGeneration=Objects.requireNonNullElse(generation,binding);
                for(var change:batch.rows()){
                    change.eventId=tx.id+"/"+tx.changes.size();
                    tx.changes.add(change);
                }
                tx.validate();
                receiver.committed(tx);
            }
        }
    }
}
