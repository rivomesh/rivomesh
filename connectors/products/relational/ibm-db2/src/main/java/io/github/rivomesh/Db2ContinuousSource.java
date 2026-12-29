package io.github.rivomesh;

import io.github.rivomesh.api.*;
import io.github.rivomesh.cdc.*;
import io.github.rivomesh.cdc.Db2LogReader.Lri;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;

/** Explicit incremental-only LUW reader. The host pins a local SDK launcher to one JDBC scope. */
final class Db2ContinuousSource implements JournalBoundSource, ReplicationProfile.BoundCapture {
    static final String ROUTE="DB2_READ_LOG_V1";
    private final Db2SnapshotSource catalog;
    private final TableSchema table;
    private final String database, scope, origin;
    private final Path launcher, socket;
    private final NativeSnapshotProvider.Login login;
    static final Set<String> SDK_ERRORS=Set.of("DB2_SDK_RUNTIME","DB2_SDK_CONNECT","DB2_SDK_ACCESS",
            "DB2_SDK_LOG","DB2_SDK_VERSION","DB2_SDK_CAPTURE_REQUIRED","DB2_SDK_TIMEOUT","DB2_SDK_UNAVAILABLE");
    private final int limit;
    private volatile boolean closed;
    private String generation;
    private Lri frontier;

    static SourceAdapter open(CaptureProvider.Context context) throws Exception {
        var settings=context.settings();
        var login=settings.login();
        JdbcOutboxSource.validateScope(settings.namespaces(),settings.sourceTables());
        var input=new DatabaseSourceProvider.NativeSettings(settings.clusterId(),login.endpoint(),login.username(),
                login.credential(),settings.expectedVersion(),true,true,settings.namespaces(),settings.sourceTables());
        var config=new Db2SourceProvider.Settings(input,context.database(),login.endpoint());
        new Db2SourceProvider().validate(config,context.maxRows());
        var catalog=new Db2SnapshotSource(config,login.jdbc());
        try { return new Db2ContinuousSource(catalog,context); }
        catch(Exception e) { catalog.close(); throw e; }
    }

    private Db2ContinuousSource(Db2SnapshotSource catalog,CaptureProvider.Context context) throws Exception {
        this.catalog=catalog;
        var settings=context.settings();
        database=context.database();
        limit=context.maxRows();
        var tables=catalog.discover();
        if(tables.size()!=1 || tables.getFirst().primaryKey.isEmpty() || limit<1) throw invalid();
        table=tables.getFirst();
        scope=Codec.sha256(Codec.encode(List.of(settings.clusterId(),settings.login().endpoint(),
                settings.login().username(),database,table.database,table.name)));
        var path=System.getProperty("rivomesh.db2."+scope+".reader","");
        login=settings.login();
        String address=System.getenv("RIVOMESH_DB2_SDK_SOCKET");
        socket=path.isEmpty() && address!=null && !address.isBlank() ? Path.of(address) : null;
        launcher=Path.of(path);
        if(socket==null && (!launcher.isAbsolute() || !Files.isRegularFile(launcher) || !Files.isExecutable(launcher)))
            throw new IllegalStateException("DB2_SDK_READER_REQUIRED");
        origin=page(null).range.baseline().getSourceId();
    }

    private static IllegalStateException invalid() { return new IllegalStateException("DB2_SDK_PAGE_INVALID"); }
    private void active() { if(closed) throw new IllegalStateException("DB2_REOPEN_REQUIRED"); }

    private String invoke(String request) throws Exception {
        active();
        if(socket!=null) {
            try {
                String response=NativeReaderSocket.request(socket,List.of(login.endpoint(),login.username(),
                        login.credential(),table.database,table.name,request),4*1024*1024+3,30);
                if(response.startsWith("OK\n")) return response.substring(3);
                String error=response.strip();
                if(SDK_ERRORS.contains(error)) throw new IllegalStateException(error);
                throw invalid();
            } catch(TimeoutException e) { throw new IllegalStateException("DB2_SDK_TIMEOUT"); }
            catch(IOException e) { throw new IllegalStateException("DB2_SDK_UNAVAILABLE"); }
        }
        var process=new ProcessBuilder(launcher.toString(),request).redirectError(ProcessBuilder.Redirect.DISCARD).start();
        try(var executor=Executors.newVirtualThreadPerTaskExecutor()) {
            try {
                process.getOutputStream().close();
                var read=executor.submit(()->process.getInputStream().readNBytes(4*1024*1024+1));
                var bytes=read.get(30,TimeUnit.SECONDS);
                if(bytes.length>4*1024*1024 || !process.waitFor(5,TimeUnit.SECONDS) || process.exitValue()!=0)
                    throw invalid();
                return new String(bytes,StandardCharsets.US_ASCII);
            } finally {
                process.descendants().forEach(ProcessHandle::destroyForcibly);
                process.destroyForcibly();
                process.getInputStream().close();
            }
        }
    }

    private record Page(Lri head, Db2LogRange range) {}
    private synchronized Page page(Lri requested) throws Exception {
        var lines=invoke(requested==null?"HEAD":requested.toString()).lines().limit(10002).toList();
        if(lines.isEmpty() || lines.size()>10001) throw invalid();
        var h=lines.getFirst().split(" ",-1);
        if(h.length!=9 || !database.equals(h[0]) || !table.database.equals(h[1]) || !table.name.equals(h[2])
                || !h[3].matches("[A-Za-z0-9_.-]{1,128}")) throw invalid();
        var head=Lri.parse(h[6]);
        var next=Lri.parse(h[7]);
        var start=requested==null?head:requested;
        if(next.compareTo(head)>0 || (requested==null && lines.size()!=1)
                || (lines.size()==1 && !head.equals(start))) throw invalid();
        // HEAD can precede allocation of the next transaction. LUW then
        // advances the high component but returns the exact requested log
        // offset. Keep the requested restart boundary only for that first row.
        var records=lines.subList(1,lines.size());
        if(requested!=null && !records.isEmpty()){
            String row=records.getFirst();
            var first=row.split(" ",4);
            if(first.length!=4) throw invalid();
            var position=Lri.parse(first[0]);
            if(position.compareTo(start)>0 && position.low()==start.low() && start.low()!=0
                    && first[2].equals("004e") && position.compareTo(next)<0){
                records=new ArrayList<>(records);
                records.set(0,start+row.substring(first[0].length()));
            }
        }
        var range=new Db2LogRange(database,scope+"/"+h[3],Integer.parseInt(h[4]),Integer.parseInt(h[5]),
                table,start,next,Integer.parseInt(h[8]),records);
        if(origin!=null && !origin.equals(range.baseline().getSourceId())) throw invalid();
        if(frontier!=null && head.compareTo(frontier)<0) throw invalid();
        frontier=head;
        return new Page(head,range);
    }

    public String type(){ return catalog.type(); }
    public String captureRouteId(){ return ROUTE; }
    public boolean hasRelationalSnapshot(){ return false; }
    public List<TableSchema> discover(){ active(); return List.of(Codec.decode(Codec.encode(table),TableSchema.class)); }
    public SourcePosition position() throws Exception { return page(null).range.baseline(); }
    public Snapshot snapshot(TableSchema requested) throws Exception {
        if(!Codec.encode(table).equals(Codec.encode(requested))) throw invalid();
        return Snapshot.positionOnly(position());
    }
    public void validateCheckpoint(SourcePosition p) {
        active();
        if(p==null || p.getFormatVersion()!=1 || !type().equals(p.getSourceType()) || !origin.equals(p.getSourceId())
                || !p.getPayload().keySet().equals(Set.of("commit","restart"))) throw invalid();
        Lri.parse(p.getPayload().get("restart"));
        Lri.parse(p.getPayload().get("commit"));
    }
    private Lri commit(SourcePosition p){ validateCheckpoint(p); return Lri.parse(p.getPayload().get("commit")); }
    public boolean covers(SourcePosition a,SourcePosition b){ return commit(a).compareTo(commit(b))>=0; }
    public boolean includes(SourcePosition p,String id){
        return id.startsWith(origin+"/") && commit(p).compareTo(Lri.parse(id.substring(origin.length()+1)))>=0;
    }
    public void checkTopology(SourcePosition p,List<SourcePosition> dependencies) throws Exception {
        if(!Codec.encode(catalog.discover()).equals(Codec.encode(discover()))) throw invalid();
        var head=page(null).head;
        var positions=new ArrayList<>(dependencies);
        if(p!=null) positions.add(p);
        for(var saved:positions)
            if(commit(saved).compareTo(head)>0 || Lri.parse(saved.getPayload().get("restart")).compareTo(head)>0)
                throw invalid();
    }
    public void validateFailover(SourcePosition p,List<SourcePosition> dependencies) throws Exception {
        checkTopology(p,dependencies);
        if(p!=null) page(Lri.parse(p.getPayload().get("restart")));
    }
    public void requireSeparateDatabase(String driver,String url,String user,String password)throws Exception {
        catalog.requireSeparateDatabase(driver,url,user,password);
    }
    public synchronized void bindGeneration(String value) {
        if(value==null || value.isBlank() || (generation!=null && !generation.equals(value)))
            throw new IllegalStateException("STREAM_GENERATION_MISMATCH");
        generation=value;
    }
    public synchronized Stream stream(SourcePosition saved,Receiver receiver)throws Exception {
        validateCheckpoint(saved);
        if(generation==null) throw new IllegalStateException("STREAM_GENERATION_MISMATCH");
        var first=page(Lri.parse(saved.getPayload().get("restart")));
        return first.range.stream(saved,first.head,lri->page(lri).range,tx->{
            active();
            if(tx.changes.size()>limit) throw invalid();
            tx.streamGeneration=generation;
            receiver.committed(tx);
        });
    }
    public void close(){ closed=true; catalog.close(); }
}
