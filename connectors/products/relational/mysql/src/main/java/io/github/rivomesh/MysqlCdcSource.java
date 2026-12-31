package io.github.rivomesh;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.api.RetainedTransactionSource;
import io.github.rivomesh.api.JdbcPermissionReview;
import static io.github.rivomesh.MysqlTableRows.cast;
import static io.github.rivomesh.MysqlTableRows.jdbc;
import static io.github.rivomesh.MysqlTableRows.quote;
import static io.github.rivomesh.MysqlTableRows.readColumns;
import static io.github.rivomesh.MysqlTableRows.readExpression;
import io.github.rivomesh.cdc.*;
import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.github.shyiko.mysql.binlog.event.*;
import java.sql.*;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;

/** MySQL GTID adapter for explicit databases. Uses complete commit boundaries and MVCC snapshot artifacts. */
public final class MysqlCdcSource implements RetainedTransactionSource {
    private static final long UNDEFINED_COMMIT_MICROS=1L<<55;
    private final MysqlCaptureSettings source;
    private final int maxTransactionRows;
    private final Set<String> databases;
    private final Map<String,List<String>> selectedTables;
    private final String generation;
    private final Map<String,TableSchema> schemas=new java.util.concurrent.ConcurrentHashMap<>();
    private MysqlSource selected;
    private Connection evaluator;
    private String sqlMode;
    private String historicalGroupUuid;

    static Instant directCommitTime(GtidEventData event,String writerUuid){
        long original=event.getOriginalCommitTimestamp();
        int version=event.getOriginalServerVersion();
        // The pinned decoder returns zero for omitted fields. A different original writer or
        // immediate timestamp indicates relayed data, whose provenance is outside this profile.
        if(original<=0||original>=UNDEFINED_COMMIT_MICROS||original!=event.getImmediateCommitTimestamp()
                ||version<80400||version>=80500||event.getImmediateServerVersion()!=version
                ||event.getMySqlGtid()==null||!event.getMySqlGtid().getServerId().toString().equalsIgnoreCase(writerUuid))
            return null;
        return Instant.ofEpochSecond(original/1_000_000L,(original%1_000_000L)*1_000L);
    }
    public MysqlCdcSource(MysqlCaptureSettings source, Set<String> databases, int maxTransactionRows, String generation) throws Exception {
        this(source, databases, maxTransactionRows, generation, Map.of());
    }

    MysqlCdcSource(MysqlCaptureSettings source, Set<String> databases, int maxTransactionRows, String generation,
                   Map<String,List<String>> selectedTables) throws Exception {
        this.selectedTables = Map.copyOf(selectedTables);
        if(databases==null||databases.isEmpty()||generation==null||generation.isEmpty())throw new IllegalArgumentException("MYSQL_SOURCE_CONFIG_INVALID");
        this.source = source;
        this.databases = new TreeSet<>(databases);
        this.maxTransactionRows = maxTransactionRows;
        this.generation = generation;
        validateFailover(null, Collections.emptyList());
    }
    @Override public String type(){return "MYSQL";}
    public String physicalIdentity(){return selected.identity();}
    MysqlSource inspectionEndpoint() { return selected; }
    Collection<TableSchema> inspectionTables() { return List.copyOf(schemas.values()); }
    @Override public void checkTopology(SourcePosition captured,List<SourcePosition> dependencies)throws Exception{
        String required=position(captured).gtidSet;for(SourcePosition p:dependencies)required=Gtids.union(required,position(p).gtidSet);
        MysqlSource candidate=new SourceSelector(source).select(position(captured),required);
        requireHistoricalGroup(candidate,captured,dependencies);
        if(!selected.identity().equals(candidate.identity()))throw new SQLTransientConnectionException("SOURCE_PRIMARY_CHANGED","08006");
    }
    @Override public void requireSeparateDatabase(String driver,String url,String username,String password)throws Exception{
        if(!"com.mysql.cj.jdbc.Driver".equals(driver))return;
        try (Connection c = source.jdbc().open(driver, url, username, password, Map.of()); Statement st = c.createStatement()) {
            try (ResultSet rs = st.executeQuery("SELECT @@global.server_uuid")) {
                if (!rs.next()) throw new IllegalStateException("SOURCE_JOURNAL_IDENTITY_UNAVAILABLE");
                if (physicalIdentity().equals(rs.getString(1)))
                    throw new IllegalArgumentException("SOURCE_JOURNAL_OR_TARGET_FEEDBACK_LOOP");
            } catch (SQLException unavailable) {
                if (unavailable.getErrorCode() != 1193) throw unavailable;
                if (!MysqlVariantProfile.verifyWithoutServerUuid(c)) throw unavailable;
            }
        }
    }
    private SourcePosition position(MysqlBinlogPosition p){Map<String,String> values=new TreeMap<>();values.put("gtidSet",p.gtidSet);values.put("file",p.file);values.put("offset",Long.toString(p.offset));values.put("serverUuid",p.sourceUuid);if(historicalGroupUuid!=null)values.put("groupUuid",historicalGroupUuid);return new SourcePosition(1,"MYSQL",source.clusterId(),values);}
    private MysqlBinlogPosition position(SourcePosition p){
        if(!"MYSQL".equals(p.getSourceType())||!source.clusterId().equals(p.getSourceId())||p.getFormatVersion()!=1)throw new IllegalArgumentException("MYSQL_POSITION_IDENTITY_MISMATCH");
        MysqlBinlogPosition result=new MysqlBinlogPosition(p.getPayload().get("file"),Long.parseLong(p.getPayload().get("offset")));result.gtidSet=Gtids.parse(p.getPayload().get("gtidSet")).toString();result.sourceUuid=p.getPayload().get("serverUuid");return result;
    }
    @Override public SourcePosition position()throws Exception{return position(selected.position());}
    SourcePosition position(Connection connection)throws Exception{return position(selected.position(connection));}
    Connection readConnection()throws SQLException{return selected.connect();}
    @Override public boolean covers(SourcePosition captured,SourcePosition required){return captured!=null&&required!=null&&Gtids.contains(position(captured).gtidSet,position(required).gtidSet);}
    public static boolean coversRetainedPosition(SourcePosition captured,SourcePosition required){
        return captured!=null&&required!=null&&captured.getFormatVersion()==1&&required.getFormatVersion()==1
                &&"MYSQL".equals(captured.getSourceType())&&"MYSQL".equals(required.getSourceType())
                &&captured.getSourceId().equals(required.getSourceId())
                &&captured.getPayload().get("gtidSet")!=null&&required.getPayload().get("gtidSet")!=null
                &&Gtids.contains(captured.getPayload().get("gtidSet"),required.getPayload().get("gtidSet"));
    }
    @Override public ConsistentRead consistentRead(List<TableSchema> tables,long gateMillis,long readMillis)throws Exception{return new MysqlConsistentRead(this,tables,gateMillis,readMillis);}
    @Override public void validateFailover(SourcePosition captured,List<SourcePosition> dependencies)throws Exception{
        String required=captured==null?"":position(captured).gtidSet;for(SourcePosition p:dependencies)required=Gtids.union(required,position(p).gtidSet);
        MysqlSource candidate=new SourceSelector(source).select(captured==null?null:position(captured),required);
        historicalGroupUuid=requireHistoricalGroup(candidate,captured,dependencies);
        selected=candidate;
        if(evaluator!=null){evaluator.close();evaluator=null;}
        try(Connection c=selected.connect();Statement st=c.createStatement();ResultSet rs=st.executeQuery("SELECT @@SESSION.sql_mode")){rs.next();sqlMode=rs.getString(1);}
    }

    private String requireHistoricalGroup(MysqlSource candidate,SourcePosition captured,List<SourcePosition> dependencies){
        String bound=historicalGroupUuid;
        var positions=new ArrayList<>(dependencies);
        if(captured!=null)positions.add(captured);
        for(SourcePosition position:positions){
            String group=position.getPayload().get("groupUuid");
            if(group==null)continue;
            if(bound!=null&&!bound.equals(group))throw new IllegalStateException("MYSQL_HISTORICAL_GROUP_CHANGED");
            bound=group;
        }
        if(bound!=null&&!bound.equalsIgnoreCase(candidate.groupIdentity()))throw new IllegalStateException("MYSQL_HISTORICAL_GROUP_CHANGED");
        return bound;
    }
    @Override public Map<String,Object> inspectDecodeBoundary(SourcePosition checkpoint)throws SQLException{
        MysqlBinlogPosition position=position(checkpoint);
        if(!Objects.equals(physicalIdentity(),position.sourceUuid))return null;
        try(Connection connection=selected.connect()){
            return MysqlDecodeBoundary.read(connection,position);
        }
    }
    @Override public Map<String,Object> verifyTransactionContents(SourcePosition checkpoint,Map<String,Object> boundary,
                                                                  java.io.OutputStream retained)throws Exception{
        Map<String,Object> proof=MysqlBinlogEvidence.verify(selected,boundary,retained);
        if(!boundary.equals(inspectDecodeBoundary(checkpoint)))throw new IllegalStateException("MYSQL_BINLOG_EVIDENCE_BOUNDARY_CHANGED");
        return proof;
    }

    @Override public SourcePosition positionAfterExclusion(SourcePosition checkpoint, Map<?, ?> verifiedBoundary,
                                                           String transactionId) {
        var payload = new LinkedHashMap<>(checkpoint.getPayload());
        payload.put("offset", (String) verifiedBoundary.get("endOffset"));
        payload.put("gtidSet", Gtids.union(payload.get("gtidSet"), transactionId));
        return new SourcePosition(checkpoint.getFormatVersion(), checkpoint.getSourceType(), checkpoint.getSourceId(), payload);
    }
    @Override public boolean includes(SourcePosition baseline,String id){return Gtids.contains(position(baseline).gtidSet,id);}
    public void useSchema(TableSchema table){table.validate();schemas.put(table.database+"\u0000"+table.name,table);}
    @Override public List<TableSchema> discover()throws Exception{
        return discoverForPermissionReview(null);
    }

    @Override public List<TableSchema> discoverForPermissionReview(
            java.util.function.Supplier<JdbcPermissionReview> permissions) throws Exception {
        try(Connection connection=selected.connect()){
            List<TableSchema> result=discover(connection);
            if (permissions != null) MysqlSourcePermissions.inspect(connection, result, permissions.get());
            result.forEach(this::useSchema);
            return result;
        }
    }

    private List<TableSchema> discover(Connection connection)throws Exception{
        List<TableSchema> result=new ArrayList<>();
        for(String database:databases){
            try(PreparedStatement check=connection.prepareStatement("SELECT SCHEMA_NAME FROM information_schema.SCHEMATA WHERE BINARY SCHEMA_NAME=?")){
                check.setString(1,database);
                try(ResultSet rows=check.executeQuery()){
                    if(!rows.next())throw new IllegalArgumentException("SOURCE_DATABASE_NOT_VISIBLE_OR_CASE_MISMATCH");
                }
            }
            try(PreparedStatement query=connection.prepareStatement("SELECT TABLE_NAME,ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_TYPE='BASE TABLE' ORDER BY TABLE_NAME")){
                query.setString(1,database);
                try(ResultSet rows=query.executeQuery()){
                    while(rows.next()){
                        String table=rows.getString(1);
                        if(!includesTable(database,table))continue;
                        if(!"InnoDB".equalsIgnoreCase(rows.getString(2)))throw new IllegalArgumentException("SOURCE_ENGINE_UNSUPPORTED");
                        result.add(describe(connection,database,table));
                    }
                }
            }
        }
        if(!selectedTables.isEmpty()&&result.size()!=selectedTables.values().stream().mapToInt(List::size).sum())
            throw new IllegalArgumentException("SOURCE_SELECTED_TABLE_NOT_VISIBLE");
        if(result.isEmpty())throw new IllegalArgumentException("SOURCE_NO_VISIBLE_TABLES");
        return result;
    }

    private boolean includesTable(String database,String table){
        return databases.contains(database)
                && (selectedTables.isEmpty()||selectedTables.getOrDefault(database,List.of()).contains(table));
    }

    public List<TableSchema> reviewedMigrationCatalog(SourcePosition before,MysqlQueryEvidence event)throws Exception{
        SourcePosition after=event.positionAfter(before);
        validateFailover(before,List.of());
        try(Connection connection=selected.connect()){
            requireMigrationHead(connection,after);
            List<TableSchema> catalog=discover(connection);
            requireMigrationHead(connection,after);
            return catalog;
        }
    }

    public byte[] reviewedMigrationQuery(SourcePosition before,MysqlQueryEvidence evidence)throws Exception{
        validateFailover(before,List.of());
        try(Connection connection=selected.connect()){
            requireMigrationHead(connection,evidence.positionAfter(before));
        }
        return MysqlBinlogEvidence.readQuery(selected,evidence);
    }

    private void requireMigrationHead(Connection connection,SourcePosition after)throws Exception{
        try(Statement sql=connection.createStatement();
            ResultSet rows=sql.executeQuery("SELECT @@GLOBAL.server_uuid,@@GLOBAL.read_only,@@GLOBAL.super_read_only")){
            if(!rows.next()||!after.getPayload().get("serverUuid").equalsIgnoreCase(rows.getString(1))
                    ||rows.getBoolean(2)||rows.getBoolean(3))
                throw new IllegalStateException("MYSQL_DDL_SOURCE_AUTHORITY_CHANGED");
        }
        SourcePosition head=position(connection);
        if(!head.getPayload().get("gtidSet").equals(after.getPayload().get("gtidSet")))
            throw new IllegalStateException("MYSQL_DDL_SOURCE_HEAD_CHANGED");
    }

    TableSchema describe(Connection c,String database,String name)throws Exception{
        return MysqlTableRows.describe(c,database,name,sqlMode);
    }
    private void context(Connection c,TableSchema table)throws Exception{try(PreparedStatement p=c.prepareStatement("SET SESSION sql_mode=?")){p.setString(1,table.properties.get("mysql.sqlMode"));p.execute();}}
    @Override public Snapshot snapshot(TableSchema table)throws Exception{
        Connection lock=selected.connect(),read=null;PreparedStatement query=null;ResultSet rows=null;boolean locked=false;
        try{
            try(Statement st=lock.createStatement()){st.setQueryTimeout(10);st.execute("FLUSH TABLES WITH READ LOCK");locked=true;}
            TableSchema current=describe(lock,table.database,table.name);
            if(!Codec.encode(current).equals(Codec.encode(table)))throw new IllegalStateException("SOURCE_SCHEMA_CHANGED_BEFORE_SNAPSHOT");
            read=selected.connect();context(read,table);read.setAutoCommit(false);
            try(Statement st=read.createStatement()){st.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ");st.execute("START TRANSACTION WITH CONSISTENT SNAPSHOT");}
            SourcePosition baseline=position(selected.position());
            String columns=readColumns(table);
            query=read.prepareStatement("SELECT "+columns+" FROM "+quote(table.database)+"."+quote(table.name),ResultSet.TYPE_FORWARD_ONLY,ResultSet.CONCUR_READ_ONLY);query.setFetchSize(Integer.MIN_VALUE);rows=query.executeQuery();
            try(Statement st=lock.createStatement()){st.execute("UNLOCK TABLES");locked=false;}
            final Connection connection=read;final PreparedStatement statement=query;final ResultSet result=rows;
            return new Snapshot(){boolean closed;
                public SourcePosition baseline(){return baseline;}
                public List<List<Cell>> next(int maximum)throws Exception{if(closed||maximum<1||maximum>10000)throw new IllegalArgumentException("SNAPSHOT_READ_INVALID");List<List<Cell>> chunk=new ArrayList<>();while(chunk.size()<maximum&&result.next()){List<Cell> row=new ArrayList<>();for(int i=0;i<table.columns.size();i++)row.add(jdbc(table,i,result,i+1));chunk.add(row);}return chunk;}
                public void close()throws Exception{closed=true;try{result.close();}finally{try{statement.close();}finally{try{connection.rollback();}finally{connection.close();}}}}
            };
        }catch(Exception failure){if(rows!=null)rows.close();if(query!=null)query.close();if(read!=null)read.close();throw failure;}
        finally{if(locked)try(Statement st=lock.createStatement()){st.execute("UNLOCK TABLES");}finally{lock.close();}else lock.close();}
    }
    private List<Cell> image(TableSchema table,Object[] values,BitSet included)throws Exception{
        if(values.length!=table.columns.size())throw new IllegalStateException("BINLOG_SCHEMA_WIDTH_CHANGED");List<Cell> row=new ArrayList<>();
        for(int i=0;i<values.length;i++){
            if(!included.get(i)){row.add(Cell.missing());continue;}
            row.add(MysqlTableRows.binlog(table, i, values[i]));
        }
        for(int i=0;i<row.size();i++)if(!row.get(i).present){
            TableSchema.Column generated=table.columns.get(i);if(!"VIRTUAL".equals(generated.generationKind))throw new IllegalStateException("BINLOG_BASE_OR_STORED_IMAGE_INCOMPLETE");
            List<Integer> fields=new ArrayList<>();List<String> columns=new ArrayList<>();for(int n=0;n<row.size();n++)if(row.get(n).present){fields.add(n);columns.add(cast(table.columns.get(n))+" AS "+quote(table.columns.get(n).name));}
            if(columns.isEmpty())throw new IllegalStateException("GENERATED_INPUTS_MISSING");
            if(evaluator==null)evaluator=selected.connect();context(evaluator,table);
            // Historical literals only. This query never fetches a current source row.
            try(PreparedStatement p=evaluator.prepareStatement("SELECT "+readExpression(generated.generationExpression,generated)+" FROM (SELECT "+String.join(",",columns)+") AS `_rivomesh_values`")){
                p.setQueryTimeout(10);for(int n=0;n<fields.size();n++){int field=fields.get(n);if(table.columns.get(field).type==TableSchema.Type.BYTES)p.setBytes(n+1,row.get(field).value==null?null:Base64.getDecoder().decode(row.get(field).value));else p.setString(n+1,row.get(field).value);}
                try(ResultSet rs=p.executeQuery()){if(!rs.next())throw new IllegalStateException("GENERATED_VALUE_MISSING");row.set(i,jdbc(table,i,rs,1));}
            }
        }
        return row;
    }
    @Override public SourcePosition proveHistoricalStart(String requested,SourcePosition headBeforeDiscovery)throws Exception{
        boolean group="GROUP_REPLICATION".equals(source.topology());
        if(!group&&!selected.isKnownNonGroupWriter())throw new IllegalArgumentException("MYSQL_HISTORICAL_START_UNSUPPORTED_PROFILE");
        if(schemas.values().stream().anyMatch(table->table.primaryKey.isEmpty()))
            throw new IllegalArgumentException("MYSQL_HISTORICAL_PRIMARY_KEY_REQUIRED");
        SourcePosition head=position();
        if(!head.equals(headBeforeDiscovery))
            throw new SQLTransientConnectionException("MYSQL_HISTORICAL_CATALOG_WINDOW_CHANGED","08006");
        if(group)return proveGroupHistoricalStart(requested,head);
        var requestedPrefix=MysqlHistoricalStart.prefix(requested);
        SourcePosition origin=MysqlHistoricalStart.origin(head,requestedPrefix);
        checkTopology(origin,List.of());
        long end=MysqlHistoricalStart.prefix(head.getPayload().get("gtidSet")).end();
        if(requestedPrefix.end()==end)return origin;

        var complete=new java.util.concurrent.atomic.AtomicBoolean();
        long[] last={requestedPrefix.end()};
        long deadline=System.nanoTime()+java.util.concurrent.TimeUnit.SECONDS.toNanos(60);
        try(Stream proof=new Capture(origin,transaction->{
            long expected=Math.addExact(last[0],1);
            if(!transaction.id.equalsIgnoreCase(requestedPrefix.uuid()+":"+expected))
                throw new IllegalStateException("MYSQL_HISTORICAL_GTID_ORDER_UNVERIFIED");
            last[0]=expected;
            if(expected==end)complete.set(true);
        },complete::get)){
            waitForHistoricalProof(proof,complete,deadline);
        }catch(Exception failure){
            if(PipelineFailure.phase(failure,PipelineFailure.Phase.SOURCE_READ)==PipelineFailure.Phase.DDL)
                throw new IllegalStateException("MYSQL_HISTORICAL_DDL_REQUIRES_COMPATIBLE_WINDOW");
            throw failure;
        }
        checkTopology(origin,List.of());
        return origin;
    }

    private SourcePosition proveGroupHistoricalStart(String requested,SourcePosition head)throws Exception{
        String group=selected.groupIdentity();
        SourcePosition origin=MysqlHistoricalStart.groupOrigin(head,requested,group);
        checkTopology(origin,List.of());
        long deadline=System.nanoTime()+java.util.concurrent.TimeUnit.SECONDS.toNanos(60);
        try(Connection connection=selected.connect()){
            MysqlHistoricalStart.proveGroupCut(connection,head,origin,deadline);
        }
        var expected=Gtids.parse(head.getPayload().get("gtidSet"));
        var verified=Gtids.parse(origin.getPayload().get("gtidSet"));
        if(!expected.isContainedWithin(verified)){
            var complete=new java.util.concurrent.atomic.AtomicBoolean();
            try(Stream proof=new Capture(origin,transaction->{
                requireGroupTransaction(transaction.id,group);
                if(!Gtids.parse(transaction.id).isContainedWithin(expected)||!verified.add(transaction.id))
                    throw new IllegalStateException("MYSQL_HISTORICAL_GTID_ORDER_UNVERIFIED");
                if(expected.isContainedWithin(verified))complete.set(true);
            },complete::get)){
                waitForHistoricalProof(proof,complete,deadline);
            }catch(Exception failure){
                if(PipelineFailure.phase(failure,PipelineFailure.Phase.SOURCE_READ)==PipelineFailure.Phase.DDL)
                    throw new IllegalStateException("MYSQL_HISTORICAL_DDL_REQUIRES_COMPATIBLE_WINDOW");
                throw failure;
            }
        }
        checkTopology(origin,List.of());
        historicalGroupUuid=group;
        return origin;
    }

    private static void waitForHistoricalProof(Stream proof,java.util.concurrent.atomic.AtomicBoolean complete,long deadline)throws Exception{
        while(!complete.get()){
            proof.check();
            if(System.nanoTime()>=deadline)throw new IllegalStateException("MYSQL_HISTORICAL_PROOF_TIMEOUT");
            Thread.sleep(50);
        }
        proof.check();
    }

    private static void requireGroupTransaction(String id,String group){
        if(!id.regionMatches(true,0,group+":",0,group.length()+1))
            throw new IllegalStateException("MYSQL_HISTORICAL_GROUP_TRANSACTION_UNSUPPORTED");
    }

    @Override public Stream stream(SourcePosition captured,Receiver receiver)throws Exception{return new Capture(captured,receiver,()->false);}
    private final class Capture implements Stream {
        final BinaryLogClient client;final Receiver receiver;final Map<Long,TableMapEventData> tableIds=new HashMap<>();final List<Change> changes=new ArrayList<>();final AtomicReference<Throwable> failure=new AtomicReference<>();
        final boolean observeCommitTime;
        volatile boolean closing,delivering;volatile long lastEvent=System.nanoTime();String gtid,committed,file;
        Instant gtidCommittedAt;
        SourcePosition checkpoint;
        Capture(SourcePosition captured,Receiver receiver,java.util.function.BooleanSupplier finished)throws Exception{
            this.receiver=receiver;checkpoint=captured;MysqlBinlogPosition p=position(captured);committed=p.gtidSet;file=p.file;
            observeCommitTime=selected.isKnownNonGroupWriter()&&source.originalTimingProfile();
            client=selected.binlogClient();
            client.setServerId(source.serverId());
            client.setGtidSet(committed);
            client.setGtidSetFallbackToPurged(false);
            client.setUseBinlogFilenamePositionInGtidMode(false);
            client.setKeepAlive(false);
            client.setHeartbeatInterval(1000);
            client.setConnectTimeout(10000);
            client.setEventDeserializer(MysqlEventDeserializer.create(tableIds));
            client.registerEventListener(e->{
                if(closing||finished.getAsBoolean()||failure.get()!=null)return;
                lastEvent=System.nanoTime();
                try{
                    if(selected.serverId()!=client.getMasterServerId())
                        throw new PipelineFailure(PipelineFailure.Phase.SOURCE_READ,new IllegalStateException("SOURCE_BACKEND_CHANGED"));
                    accept(e);
                }catch(Throwable problem){recordFailure(PipelineFailure.Phase.SOURCE_DECODE,problem);}
            });
            client.registerLifecycleListener(new BinaryLogClient.AbstractLifecycleListener(){
                public void onCommunicationFailure(BinaryLogClient c,Exception e){recordFailure(PipelineFailure.Phase.SOURCE_READ,e);}
                public void onEventDeserializationFailure(BinaryLogClient c,Exception e){
                    recordFailure(PipelineFailure.Phase.SOURCE_DECODE,
                            new SyncFailure("BINLOG_EVENT_DECODE_FAILED","SOURCE_DECODE",false,"BINLOG_EVENT_DECODE_FAILED",e,null,0,null));
                }
                public void onDisconnect(BinaryLogClient c){recordFailure(PipelineFailure.Phase.SOURCE_READ,new java.io.IOException("MYSQL_STREAM_DISCONNECTED"));}
            });
            try{client.connect(10000);}catch(Exception e){closing=true;receiver.cancelled();client.disconnect();throw e;}
        }
        private void recordFailure(PipelineFailure.Phase phase,Throwable problem){
            if(!closing)failure.compareAndSet(null,problem instanceof PipelineFailure?problem:new PipelineFailure(phase,problem));
        }
        TableSchema table(long id){TableMapEventData map=tableIds.get(id);if(map==null)throw new IllegalStateException("BINLOG_TABLE_MAP_MISSING");if(!includesTable(map.getDatabase(),map.getTable()))return null;TableSchema table=schemas.get(map.getDatabase()+"\u0000"+map.getTable());if(table==null||table.columns.size()!=map.getColumnTypes().length)throw new IllegalStateException("BINLOG_SCHEMA_CHANGED");return table;}
        void row(TableSchema t,Change.Operation operation,Object[] before,BitSet beforeMask,Object[] after,BitSet afterMask)throws Exception{
            if(t==null)return;if(gtid==null)throw new IllegalStateException("BINLOG_GTID_MISSING");if(changes.size()>=maxTransactionRows)throw new IllegalStateException("TRANSACTION_ROW_LIMIT");Change ch=new Change();ch.tableId=t.id;ch.schemaVersion=t.version;ch.operation=operation;ch.eventId=gtid+":"+changes.size();if(before!=null)ch.before=image(t,before,beforeMask);if(after!=null)ch.after=image(t,after,afterMask);changes.add(ch);
        }
        void commit(EventHeaderV4 header)throws Exception{
            if(gtid==null)throw new IllegalStateException("BINLOG_GTID_MISSING");
            if(historicalGroupUuid!=null)requireGroupTransaction(gtid,historicalGroupUuid);
            String next=Gtids.union(committed,gtid);
            MysqlBinlogPosition p=new MysqlBinlogPosition(file,header.getNextPosition());
            p.gtidSet=next;p.sourceUuid=selected.identity();
            SourceTransaction tx=new SourceTransaction();
            tx.id=gtid;tx.streamGeneration=generation;tx.position=position(p);tx.sourceCommittedAt=gtidCommittedAt;
            tx.changes.addAll(changes);tx.validate();delivering=true;
            try{receiver.committed(tx);}finally{lastEvent=System.nanoTime();delivering=false;}
            checkpoint=tx.position;committed=next;changes.clear();gtid=null;gtidCommittedAt=null;
        }
        void accept(Event e)throws Exception{
            EventData data=e.getData();EventHeaderV4 h=e.getHeader();
            MysqlEventDeserializer.requireSupported(h.getEventType());
            if(data instanceof RotateEventData){if(gtid!=null||!changes.isEmpty())throw new IllegalStateException("BINLOG_ROTATE_INSIDE_TRANSACTION");file=((RotateEventData)data).getBinlogFilename();tableIds.clear();}
            else if(data instanceof GtidEventData event){
                if(gtid!=null)throw new IllegalStateException("BINLOG_TRANSACTION_UNFINISHED");
                gtid=event.getGtid();Gtids.parse(gtid);
                if(observeCommitTime&&h.getEventType()==EventType.GTID&&h.getServerId()==selected.serverId())
                    gtidCommittedAt=directCommitTime(event,selected.identity());
            }
            else if(data instanceof TableMapEventData){TableMapEventData map=(TableMapEventData)data;tableIds.put(map.getTableId(),map);table(map.getTableId());}
            else if(data instanceof WriteRowsEventData){WriteRowsEventData r=(WriteRowsEventData)data;TableSchema t=table(r.getTableId());for(Object[] a:r.getRows())row(t,Change.Operation.INSERT,null,null,a,r.getIncludedColumns());}
            else if(data instanceof DeleteRowsEventData){DeleteRowsEventData r=(DeleteRowsEventData)data;TableSchema t=table(r.getTableId());for(Object[] b:r.getRows())row(t,Change.Operation.DELETE,b,r.getIncludedColumns(),null,null);}
            else if(data instanceof UpdateRowsEventData){UpdateRowsEventData r=(UpdateRowsEventData)data;TableSchema t=table(r.getTableId());for(Map.Entry<java.io.Serializable[],java.io.Serializable[]> pair:r.getRows())row(t,Change.Operation.UPDATE,pair.getKey(),r.getIncludedColumnsBeforeUpdate(),pair.getValue(),r.getIncludedColumns());}
            else if(data instanceof XidEventData)commit(h);
            else if(data instanceof QueryEventData event){
                String command=event.getSql().trim();
                if(command.equalsIgnoreCase("BEGIN"))return;
                if(command.equalsIgnoreCase("ROLLBACK"))changes.clear();
                else if(!command.equalsIgnoreCase("COMMIT")){
                    if(!changes.isEmpty())throw new PipelineFailure(PipelineFailure.Phase.DDL,
                            new IllegalStateException(MysqlQueryEvidence.FAILURE_CODE));
                    throw MysqlQueryEvidence.stop(checkpoint,gtid,selected.identity(),file,
                            h.getNextPosition()-h.getEventLength(),h.getNextPosition(),event.getDatabase(),event.getSql());
                }
                commit(h);
            }
        }
        public void check()throws Exception{Throwable e=failure.get();if(e instanceof Exception)throw (Exception)e;if(e!=null)throw new IllegalStateException("MYSQL_CAPTURE_FAILED",e);if(!client.isConnected()||(!delivering&&System.nanoTime()-lastEvent>java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(source.binlogIdleTimeoutMillis())))throw new PipelineFailure(PipelineFailure.Phase.SOURCE_READ,new java.io.IOException("MYSQL_STREAM_IDLE_OR_DISCONNECTED"));}
        public void close()throws Exception{closing=true;receiver.cancelled();client.disconnect();}
    }
    @Override public void close()throws Exception{if(evaluator!=null){evaluator.close();evaluator=null;}}
}
