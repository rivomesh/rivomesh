package io.github.rivomesh;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.*;
import io.github.rivomesh.cdc.PipelineFailure.Phase;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;

/** Runs one source order with restartable snapshot artifacts and independent target transactions. */
public final class PipelineEngine implements AutoCloseable {
    private final PipelineConfig config;
    private final JournalDurability durability;

    @FunctionalInterface
    public interface JournalDurability {
        void retain(JdbcJournal journal, Journal.Lease lease) throws Exception;
    }
    private volatile boolean stopped;
    private volatile SourceAdapter.Stream activeStream;
    private interface Health {void check()throws Exception;}
    private Health topology;
    private static final class SourceFailure extends Exception {SourceFailure(Exception cause){super("SOURCE_OR_JOURNAL_FAILED",cause);}}
    public PipelineEngine(PipelineConfig config) {
        this(config, (journal, lease) -> {});
    }
    public PipelineEngine(PipelineConfig config, JournalDurability durability) {
        config.validate();
        this.config = config;
        this.durability = java.util.Objects.requireNonNull(durability);
    }
    private void check(AtomicReference<Throwable> heartbeat,SourceAdapter.Stream capture)throws Exception{
        if(stopped)throw new InterruptedException("PIPELINE_STOPPED");
        Throwable failure=heartbeat.get();
        if(failure!=null)throw new SourceFailure(new PipelineFailure(Phase.JOURNAL_STORAGE,failure));
        try{if(capture!=null)capture.check();if(topology!=null)topology.check();}
        catch(Exception e){throw new SourceFailure(e);}
    }
    public void run()throws Exception{
        if(config.kafkaHistoryFromFirstSend!=(config.kafkaPhysicalGrant!=null&&config.kafkaPhysicalGrant.historyOrigin()!=null))
            throw new IllegalStateException("KAFKA_HISTORY_ORIGIN_MANAGED_GRANT_REQUIRED");
        config.prepareLocalDirectory();JdbcJournal localKeeper=null;
        boolean checkpointRecoveryAttempted = false;
        try{while(!stopped)try{
            // Keep a LOCAL automatic server alive across Busy/PAUSED/reconnect loops.
            // Repeatedly closing the owning JVM's last connection churns its lock file
            // and prevents same-host status/resume clients from completing a handoff.
            if("LOCAL".equals(config.journal.mode)&&localKeeper==null)localKeeper=new JdbcJournal(runtimeJournalSettings());
            if(runOwner())return;
        }
        catch(InterruptedException end){if(!stopped)throw end;}
        catch(Exception failure){
            if(stopped)return;
            String leaseCode = journalLeaseCode(failure);
            boolean paused = failure instanceof JdbcJournal.PipelinePaused;
            Phase phase = leaseCode != null || paused ? Phase.JOURNAL_STORAGE
                    : PipelineFailure.phase(failure, Phase.JOURNAL_STORAGE);
            String code = leaseCode != null ? leaseCode : paused ? "PIPELINE_PAUSED"
                    : sourceErrorCode(failure, phase, config.effectiveSourceType());
            if (!paused) FailureDiagnostics.emit(phase.name(),code,null,failure);
            if (leaseCode == null && !paused) {
                if (LocalJournalCheckpointRecovery.DAMAGED.equals(code) && localKeeper != null
                        && !checkpointRecoveryAttempted && config.gaussDbFullAndIncremental()
                        && GaussDbCdcSource.centralizedB(config.source)) {
                    checkpointRecoveryAttempted = true;
                    System.err.println("PIPELINE_DIAGNOSTIC " + phase.name() + " " + code);
                    try {
                        if (LocalJournalCheckpointRecovery.recover(config, localKeeper, this::confirmLocalJournalBoundary, () -> stopped)) {
                            System.err.println(LocalJournalCheckpointRecovery.RECOVERED);
                            continue;
                        }
                    } catch (InterruptedException cancelled) {
                        if (stopped) return;
                        throw cancelled;
                    } catch (JdbcJournal.Busy occupied) {
                        checkpointRecoveryAttempted = false;
                        System.err.println("PIPELINE_RETRY Busy JOURNAL_STORAGE JOURNAL_BUSY " + config.retryDelayMillis);
                        Thread.sleep(config.retryDelayMillis);
                        continue;
                    } catch (Exception recoveryFailure) {
                        failure.addSuppressed(recoveryFailure);
                        code = LocalJournalCheckpointRecovery.UNVERIFIED;
                    }
                }
                System.err.println("PIPELINE_DIAGNOSTIC "+phase.name()+" "+code);
                if(!canRetry(failure,phase,"LOCAL".equals(config.journal.mode)))throw failure;
            }
            System.err.println("PIPELINE_RETRY "+failure.getClass().getSimpleName()+" "+phase.name()+" "+code+" "+config.retryDelayMillis);
            Thread.sleep(config.retryDelayMillis);
        }}finally{if(localKeeper!=null)localKeeper.close();}
    }

    private SourcePosition confirmLocalJournalBoundary(LocalJournalCheckpointRecovery.Boundary boundary) throws Exception {
        boundary.requireReceipt(JdbcSink.readPostgresCheckpoint(config.targetSettings(config.targets.getFirst(), boundary.generation())));
        try (var source = new GaussDbCdcSource(config, boundary.generation())) {
            return source.confirmJournalRecoveryPosition(boundary.baseline(), boundary.transactionId());
        }
    }
    private JdbcJournal.Settings runtimeJournalSettings(){
        return config.kafkaHistoryFromFirstSend?config.existingJournalSettings():config.journalSettings();
    }
    private boolean runOwner()throws Exception{
        ScheduledExecutorService scheduler=Executors.newSingleThreadScheduledExecutor(r->{Thread t=new Thread(r,"v3-journal-heartbeat");t.setDaemon(true);return t;});
        JdbcJournal.Settings storage=runtimeJournalSettings();
        try(JdbcJournal journal=new JdbcJournal(storage)){
            boolean streaming=!config.onlySnapshots();
            String owner=config.nodeId.substring(0,Math.min(118,config.nodeId.length()))
                    +"-"+UUID.randomUUID().toString().substring(0,8);
            if(!streaming&&journal.snapshotPipelineComplete(config.fingerprint(),config.subscribers())){
                finishSnapshotCleanup(journal,owner);
                return true;
            }
            // Check physical identity before any journal DDL can enter the source binlog.
            SourceAdapter probe;
            try{probe=PipelineSources.open(config,"probe");}
            catch(Exception e){throw new PipelineFailure(Phase.SOURCE_CONNECT,e);}
            try(SourceAdapter source=probe){
                source.requireSeparateDatabase(storage.driver,storage.url,storage.username,storage.password);
            }
            String fingerprint=config.fingerprint();
            journal.initialize(fingerprint,null,config.subscribers());
            Journal.Lease lease=journal.claim(owner,config.leaseMillis,fingerprint);
            AtomicReference<Throwable> heartbeat=new AtomicReference<>();
            Phase phase=Phase.SOURCE_CONNECT;
            try(var leased=openLeasedSource(scheduler,journal,lease,heartbeat)){
                SourceAdapter source = leased.source();
                String sourceGeneration = leased.generation();
                phase=Phase.JOURNAL_STORAGE;
                durability.retain(journal, lease);
                SourcePosition captured=journal.captured();
                List<SourcePosition> dependencies=journal.dependencies();
                phase=Phase.SOURCE_CONNECT;
                source.validateFailover(captured,dependencies);
                long[] checked={System.nanoTime()};
                topology=streaming?()->{
                    if(System.nanoTime()-checked[0]<TimeUnit.MILLISECONDS.toNanos(config.source.healthCheckMillis))return;
                    SourcePosition latest;
                    List<SourcePosition> required;
                    try{latest=journal.captured();required=journal.dependencies();}
                    catch(Exception e){throw new PipelineFailure(Phase.JOURNAL_STORAGE,e);}
                    try{source.checkTopology(latest,required);}
                    catch(Exception e){throw new PipelineFailure(Phase.SOURCE_CONNECT,e);}
                    checked[0]=System.nanoTime();
                }:null;
                var historicalProfile = config.postgresHistoricalStart() ? HistoricalStarts.require(source.type()) : null;
                boolean historical=config.mysqlStartGtidSet!=null||config.sqlServerHistoricalStart()
                        ||historicalProfile!=null||config.oracleHistoricalStart()||config.gaussDbHistoricalStart();
                SourcePosition headBeforeDiscovery=null;
                if(config.mysqlStartGtidSet!=null&&captured==null){
                    phase=Phase.SOURCE_READ;
                    headBeforeDiscovery=source.position();
                }
                if(streaming&&captured==null&&!historical){
                    phase=Phase.SOURCE_READ;
                    captured=source.position();
                    phase=Phase.JOURNAL_STORAGE;
                    journal.baseline(lease,captured);
                    durability.retain(journal, lease);
                }
                phase=Phase.JOURNAL_STORAGE;
                List<TableSchema> existing=journal.schemas();
                phase=Phase.SOURCE_DISCOVERY;
                List<TableSchema> discovered=source instanceof OracleCdcSource oracle
                        ? oracle.discoverForReplay(journal,existing)
                        : source instanceof GaussDbCdcSource gauss && captured != null && JdbcGaussDdlReplay.supports(config)
                        ? gauss.discoverForReplay(journal,existing) : source.discover();
                Map<String,TableSchema> schemas=new LinkedHashMap<>();
                for(TableSchema table:discovered)schemas.put(table.id,table);
                phase=Phase.DDL;
                if(historical&&captured!=null&&existing.size()!=schemas.size())
                    throw new IllegalStateException("SOURCE_SCHEMA_CHANGED_REQUIRES_PLAN");
                for(TableSchema table:existing){
                    TableSchema current=schemas.get(table.id);
                    if(current==null)throw new IllegalStateException("SOURCE_SCHEMA_CHANGED_REQUIRES_PLAN");
                    current.version=table.version;
                    if(!Codec.encode(table).equals(Codec.encode(current)))
                        throw new IllegalStateException("SOURCE_SCHEMA_CHANGED_REQUIRES_PLAN");
                }
                tableRoutes(config,schemas.values(),null);
                SourcePosition historicalStart=null;
                Map<String,SourcePosition> historicalStarts=Map.of();
                if(historical&&captured==null){
                    phase=Phase.SOURCE_READ;
                    if(historicalProfile!=null)historicalStart=historicalProfile.prove(source);
                    else if(source instanceof SqlServerCdcSource sqlServer)historicalStart=sqlServer.proveHistoricalStart();
                    else if(source instanceof OracleCdcSource oracle)historicalStart=oracle.proveHistoricalStart();
                    else if(source instanceof GaussDbCdcSource)historicalStart=source.position();
                    else historicalStart=((MysqlCdcSource)source).proveHistoricalStart(config.mysqlStartGtidSet,headBeforeDiscovery);
                }
                phase=Phase.JOURNAL_STORAGE;
                for(TableSchema table:schemas.values())journal.saveSchema(lease,table);
                if (historical) {
                    if (captured == null && config.gaussDbFullAndIncremental()) {
                        phase = Phase.SOURCE_SNAPSHOT;
                        prepareGaussSnapshot(journal, lease, (GaussDbCdcSource) source, historicalStart, schemas.values(), heartbeat);
                        phase = Phase.JOURNAL_STORAGE;
                    }
                    if (config.gaussDbPostgresHistoricalStart()) {
                        // This start is part of the journal fingerprint. Relational targets use
                        // the baseline receipt, with no separate publication-start checkpoint.
                        if (!config.gaussDbFullAndIncremental())
                            historicalStart = ((GaussDbCdcSource) source).configuredStart();
                    } else {
                        historicalStarts = journal.subscriptionStarts(lease, historicalStart);
                        if (historicalStarts.isEmpty()) throw new IllegalStateException("TARGET_START_POSITION_MISSING");
                        SourcePosition durableStart = historicalStarts.values().iterator().next();
                        if (historicalStart != null && !historicalStart.equals(durableStart)
                                || historicalStarts.values().stream().anyMatch(start -> !durableStart.equals(start)))
                            throw new IllegalStateException("TARGET_START_POSITION_CHANGED");
                        historicalStart = durableStart;
                    }
                    if (captured == null) {
                        captured=historicalStart;
                        journal.baseline(lease,captured);
                        durability.retain(journal,lease);
                    }
                }
                phase=Phase.SOURCE_CONNECT;
                if(streaming&&source instanceof PostgresqlCdcSource postgres){
                    phase=Phase.JOURNAL_STORAGE;
                    var approval=PostgresTruncateRecovery.pending(config,journal,captured,sourceGeneration);
                    postgres.approveTruncate(approval==null?null:approval.captureProof());
                    phase=Phase.SOURCE_CONNECT;
                }
                try(SourceAdapter.Stream capture=streaming?source.stream(captured,new SourceAdapter.Receiver(){
                    volatile boolean cancelled;
                    public void cancelled(){cancelled=true;}
                    public void awaitAcknowledged(SourcePosition position)throws Exception{
                        long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(30);
                        while(!cancelled&&!stopped&&heartbeat.get()==null&&System.nanoTime()<deadline){
                            var status=journal.status();
                            if(!position.equals(journal.captured()))return;
                            long sequence=((Number)status.get("lastSequence")).longValue();
                            var subscriptions=journal.subscriptions();
                            var streamingTargets=subscriptions.stream().filter(sub->!storage.snapshotOnlyTargets.contains(sub.id)).toList();
                            if(streamingTargets.stream().anyMatch(sub->!"RUNNING".equals(sub.state))
                                    ||streamingTargets.stream().allMatch(sub->sub.acknowledged==sequence))return;
                            Thread.sleep(Math.min(250,config.pollIntervalMillis));
                        }
                    }
                    public void committed(SourceTransaction transaction)throws Exception{
                        long reserve;
                        try{reserve=NormalizationBudget.reserve(transaction,schemas);}
                        catch(Exception failure){throw new PipelineFailure(Phase.NORMALIZE,failure);}
                        boolean waiting=false;
                        while(!cancelled&&!stopped){
                            try{
                                journal.append(lease,transaction,reserve);
                                durability.retain(journal, lease);
                                if(waiting)System.err.println("JOURNAL_BACKPRESSURE_CLEARED");
                                return;
                            }
                            catch(JdbcJournal.Capacity full){
                                if(Math.addExact(Codec.encode(transaction).getBytes(java.nio.charset.StandardCharsets.UTF_8).length,reserve)>config.journal.maxBytes)
                                    throw new PipelineFailure(Phase.JOURNAL_STORAGE,new IllegalStateException("TRANSACTION_EXCEEDS_JOURNAL_QUOTA"));
                                if(!waiting){waiting=true;System.err.println("JOURNAL_BACKPRESSURE");}Thread.sleep(Math.max(250,config.pollIntervalMillis));
                            }
                            catch(JdbcJournal.Fenced fenced){throw fenced;}
                            catch(Exception failure){throw new PipelineFailure(Phase.JOURNAL_STORAGE,failure);}
                        }throw new InterruptedException("CAPTURE_DELIVERY_CANCELLED");
                    }
                }):null){
                    activeStream=capture;
                    check(heartbeat,capture);
                    System.err.println("PIPELINE_DIAGNOSTIC CLEAR");
                    Map<String,Journal.SnapshotState> snapshots=new LinkedHashMap<>();Map<String,SourcePosition> baselines=new LinkedHashMap<>();
                    for(TableSchema table:schemas.values()){
                        phase=Phase.JOURNAL_STORAGE;
                        check(heartbeat,capture);
                        Journal.SnapshotState snapshot=journal.snapshot("source",table.id);
                        if(snapshot==null||!"COMPLETE".equals(snapshot.state)){
                            if(config.gaussDbFullAndIncremental()){
                                throw new IllegalStateException("GAUSSDB_CDC_BASELINE_SNAPSHOT_MISSING");
                            }else if(historical){
                                snapshot=journal.beginSnapshot(lease,"source",table,historicalStart);
                                journal.finishSnapshot(lease,snapshot);
                            }else{
                                phase=Phase.SOURCE_SNAPSHOT;
                                try(SourceAdapter.Snapshot read=source.snapshot(table)){
                                    phase=Phase.JOURNAL_STORAGE;
                                    snapshot=journal.beginSnapshot(lease,"source",table,read.baseline());
                                    while(true){
                                        check(heartbeat,capture);
                                        phase=Phase.SOURCE_SNAPSHOT;
                                        List<List<Cell>> rows=read.next(config.chunkSize);
                                        phase=Phase.JOURNAL_STORAGE;
                                        if(rows.isEmpty())break;
                                        journal.appendSnapshot(lease,snapshot,snapshot.nextPart,rows);
                                        durability.retain(journal, lease);
                                    }
                                    journal.finishSnapshot(lease,snapshot);
                                }
                            }
                        }
                        if(streaming)while(!journal.seedIdentities(lease,table,snapshot))check(heartbeat,capture);
                        snapshots.put(table.id,snapshot);baselines.put(table.id,snapshot.baseline);
                    }
                    phase=Phase.JOURNAL_STORAGE;
                    Map<String,SourcePosition> starts=historical?historicalStarts
                            :initialSubscriptionStarts(journal,lease,source,baselines.values());
                    durability.retain(journal, lease);
                    String generation=(String)journal.status().get("generation");
                    try(SinkGroup subscribers=new SinkGroup(journal,lease,generation,source,heartbeat,capture,schemas,snapshots,baselines,starts)){
                        while(!stopped){
                            check(heartbeat,capture);
                            subscribers.check();
                            if(streaming)journal.collect(lease,1000);
                            boolean completed=!streaming&&journal.snapshotsComplete();
                            long released=journal.collectSnapshots(lease,1000);
                            if(completed&&released==0)return true;
                            Thread.sleep(config.pollIntervalMillis);
                        }
                    }
                }finally{activeStream=null;topology=null;}
            }catch(Exception failure){
                if(failure instanceof InterruptedException||journalLeaseCode(failure)!=null)throw failure;
                boolean capacity=hasCapacityCause(failure);
                Phase failedPhase=capacity?Phase.JOURNAL_STORAGE:PipelineFailure.phase(failure,phase);
                if(!stopped&&!canRetry(failure,failedPhase,"LOCAL".equals(config.journal.mode))){
                    if (failedPhase == Phase.JOURNAL_STORAGE || failedPhase == Phase.JOURNAL_ACK) {
                        FailureDiagnostics.journalFailure(failedPhase, failure);
                    }
                    try{journal.failPipeline(lease,capacity?"JOURNAL_WORKSPACE_REQUIRES_QUOTA_PLAN":sourceErrorCode(failure,failedPhase,config.effectiveSourceType()),
                            failedPhase,OracleArchiveRead.failedDdl(failure),PostgresRelationEvidence.failedRelation(failure),
                            PostgresTruncateEvidence.failedTruncate(failure),MysqlQueryEvidence.failedQuery(failure));}catch(JdbcJournal.Fenced ignored){/* a newer owner/control already decided */}catch(Exception save){failure.addSuppressed(save);}
                }
                throw new PipelineFailure(failedPhase,failure);
            }finally{
                scheduler.shutdown();
                try { scheduler.awaitTermination(5,TimeUnit.SECONDS); }
                finally { journal.release(lease); }
            }
        }finally{scheduler.shutdown();}
        return false;
    }

    private record LeasedSource(SourceAdapter source, String generation) implements AutoCloseable {
        @Override public void close() throws Exception { source.close(); }
    }

    private LeasedSource openLeasedSource(ScheduledExecutorService scheduler, JdbcJournal journal,
                                          Journal.Lease lease, AtomicReference<Throwable> heartbeat) throws Exception {
        String generation;
        try {
            scheduler.scheduleAtFixedRate(() -> {
                try { journal.heartbeat(lease, config.leaseMillis); }
                catch (Throwable failure) { heartbeat.compareAndSet(null, failure); }
            }, config.heartbeatMillis, config.heartbeatMillis, TimeUnit.MILLISECONDS);
            generation = (String) journal.status().get("generation");
        } catch (Exception failure) {
            throw new PipelineFailure(Phase.JOURNAL_STORAGE, failure);
        }
        return new LeasedSource(PipelineSources.open(config, generation), generation);
    }

    private void prepareGaussSnapshot(JdbcJournal journal, Journal.Lease lease, GaussDbCdcSource source,
                                      SourcePosition cut, Collection<TableSchema> tables,
                                      AtomicReference<Throwable> heartbeat) throws Exception {
        // position() has validated the start before any snapshot data can be saved.
        for (TableSchema table : tables) {
            check(heartbeat, null);
            var completed = journal.snapshot("source", table.id);
            boolean replace = config.gaussDbHistoricalStart() && GaussDbCdcSource.coordinator(config.source);
            if (completed != null && "COMPLETE".equals(completed.state)) {
                if (cut.equals(completed.baseline)) continue;
                if (!replace) throw new IllegalStateException("TARGET_START_POSITION_CHANGED");
            }
            try (var rows = source.snapshot(table)) {
                var snapshot = replace ? journal.beginUnpublishedSourceSnapshot(lease, table, cut)
                        : journal.beginSnapshot(lease, "source", table, cut);
                while (true) {
                    check(heartbeat, null);
                    var chunk = rows.next(config.chunkSize);
                    if (chunk.isEmpty()) break;
                    journal.appendSnapshot(lease, snapshot, snapshot.nextPart, chunk);
                    durability.retain(journal, lease);
                }
                journal.finishSnapshot(lease, snapshot);
            }
        }
        source.verifySnapshotCut();
    }

    private Map<String,SourcePosition> initialSubscriptionStarts(JdbcJournal journal,Journal.Lease lease,
                                                                 SourceAdapter source,Collection<SourcePosition> baselines)throws Exception{
        if(config.targets.stream().noneMatch(PipelineConfig.Target::usesPublicationStart))
            return Map.of();
        var starts=journal.subscriptionStarts(lease,null);
        if(!starts.isEmpty())return starts;
        if(!source.hasRelationalSnapshot()){
            if(baselines.size()!=1)throw new IllegalStateException("MESSAGE_SOURCE_START_POSITION_MISSING");
            return journal.subscriptionStarts(lease,baselines.iterator().next());
        }
        SourcePosition newest=journal.captured();
        for(SourcePosition baseline:baselines){
            if(source.covers(newest,baseline))continue;
            if(!source.covers(baseline,newest))throw new IllegalStateException("TARGET_START_POSITION_INCOMPARABLE");
            newest=baseline;
        }
        if(newest==null)throw new IllegalStateException("TARGET_START_POSITION_MISSING");
        return journal.subscriptionStarts(lease,newest);
    }

    private void finishSnapshotCleanup(JdbcJournal journal,String owner)throws Exception{
        if((long)journal.status().get("snapshotBytes")==0)return;
        Journal.Lease lease=journal.claim(owner,config.leaseMillis);
        try{
            while(journal.collectSnapshots(lease,1000)>0)journal.heartbeat(lease,config.leaseMillis);
            if((long)journal.status().get("snapshotBytes")!=0)
                throw new IllegalStateException("TARGET_SNAPSHOT_CLEANUP_INCOMPLETE");
        }finally{journal.release(lease);}
    }

    /** One bounded batch loop per destination; stalled target I/O cannot hold another destination's thread. */
    private final class SinkGroup implements AutoCloseable {
        final List<Thread> threads=new ArrayList<>();
        final AtomicReference<Throwable> failure=new AtomicReference<>();
        volatile boolean closing;
        SinkGroup(JdbcJournal journal,Journal.Lease lease,String generation,SourceAdapter source,
                  AtomicReference<Throwable> heartbeat,SourceAdapter.Stream capture,Map<String,TableSchema> schemas,
                  Map<String,Journal.SnapshotState> snapshots,Map<String,SourcePosition> baselines,
                  Map<String,SourcePosition> starts){
            try{
                for(PipelineConfig.Target target:config.targets){
                    Thread thread=new Thread(()->runTarget(target,journal,lease,generation,source,heartbeat,capture,schemas,snapshots,baselines,starts.get(target.id)),"rivomesh-sink-"+target.id);
                    thread.setDaemon(true);threads.add(thread);thread.start();
                }
            }catch(Throwable problem){close();throw problem;}
        }
        void check()throws Exception{Throwable error=failure.get();if(error instanceof Exception)throw (Exception)error;if(error!=null)throw new IllegalStateException("SUBSCRIBER_WORKER_FAILED",error);}
        boolean active(){return !closing&&!stopped;}
        void healthy(AtomicReference<Throwable> heartbeat,SourceAdapter.Stream capture)throws Exception{
            if(!active()||Thread.currentThread().isInterrupted())throw new InterruptedException("SUBSCRIBER_STOPPED");
            Throwable problem=heartbeat.get();if(problem!=null)throw new SourceFailure(new PipelineFailure(Phase.JOURNAL_STORAGE,problem));
            try{if(capture!=null)capture.check();}catch(Exception problemAtSource){throw new SourceFailure(problemAtSource);}
        }
        void runTarget(PipelineConfig.Target target,JdbcJournal journal,Journal.Lease lease,String generation,SourceAdapter source,
                       AtomicReference<Throwable> heartbeat,SourceAdapter.Stream capture,Map<String,TableSchema> schemas,
                       Map<String,Journal.SnapshotState> snapshots,Map<String,SourcePosition> baselines,SourcePosition start){
            SinkAdapter sink=null;FanoutDispatcher dispatcher=null;
            try{
                while(active()){
                    healthy(heartbeat,capture);
                    Journal.Subscription subscription=null;for(Journal.Subscription sub:journal.subscriptions())if(target.id.equals(sub.id))subscription=sub;
                    if(subscription==null)throw new IllegalStateException("SUBSCRIPTION_NOT_FOUND");
                    if(!"RUNNING".equals(subscription.state)){Thread.sleep(config.pollIntervalMillis);continue;}
                    SubscriberFailure preparation=new SubscriberFailure();preparation.phase=SubscriberFailure.Phase.TARGET_ACTIVATE;
                    if(dispatcher==null)try{
                        if(sink==null){
                            if(target.product.jdbcSink()&&target.product!=TargetProduct.OCEANBASE){
                                var settings=config.targetSettings(target,generation);
                                source.requireSeparateDatabase(settings.driver,settings.url,settings.username,settings.password);
                            }
                            sink=PipelineSinks.open(config,target,generation,journal,lease,subscription.acknowledged);
                        }
                        if(sink instanceof JdbcSink sql && target.effectiveSyncMode()==PipelineConfig.SyncMode.INCREMENTAL_ONLY
                                && source.hasRelationalSnapshot())
                            SnapshotDispatcher.prepareVerifiedBaseline(journal,lease,sql,schemas.values(),snapshots,()->healthy(heartbeat,capture),preparation);
                        else if(sink instanceof ClickHouseSink clickhouse&&clickhouse.hasBackupBaseline()){
                            preparation.phase=SubscriberFailure.Phase.TARGET_PREPARE;
                            clickhouse.prepareVerifiedBaseline(journal,lease,schemas.values(),snapshots,()->healthy(heartbeat,capture));
                        }
                        else if(sink instanceof DorisSink doris&&doris.hasParquetBaseline()){
                            preparation.phase=SubscriberFailure.Phase.TARGET_PREPARE;
                            doris.prepareVerifiedBaseline(journal,lease,schemas.values(),snapshots,()->healthy(heartbeat,capture),preparation);
                        }
                        else if(sink instanceof HiveSink hive&&hive.hasHdfsBaseline()){
                            preparation.phase=SubscriberFailure.Phase.TARGET_PREPARE;
                            hive.prepareVerifiedBaseline(journal,lease,schemas.values(),snapshots,()->healthy(heartbeat,capture),preparation);
                        }
                        else if(sink instanceof Gbase8aSink gbase&&gbase.hasExportBaseline()){
                            preparation.phase=SubscriberFailure.Phase.TARGET_PREPARE;
                            gbase.prepareVerifiedBaseline(journal,lease,schemas.values(),snapshots,()->healthy(heartbeat,capture),preparation);
                        }
                        else if(start==null)
                            SnapshotDispatcher.prepare(journal,lease,sink,schemas.values(),snapshots,()->healthy(heartbeat,capture),preparation);
                        else
                            SnapshotDispatcher.prepareForChanges(lease,sink,schemas.values(),()->healthy(heartbeat,capture),preparation);
                        if(target.effectiveSyncMode()==PipelineConfig.SyncMode.SNAPSHOT_ONLY){
                            try{journal.completeSnapshotDelivery(lease,target.id,snapshots.size());}
                            catch(JdbcJournal.Fenced fenced){throw fenced;}
                            catch(Exception failure){throw new FanoutDispatcher.JournalFailure(Phase.JOURNAL_ACK,failure);}
                            return;
                        }
                        if(subscription.errorCode!=null){
                            try{journal.retrying(lease,target.id,null);}catch(Exception storageFailure){throw new SourceFailure(storageFailure);}
                            FailureDiagnostics.targetRetryCleared(target.id);
                        }
                        dispatcher = new FanoutDispatcher(journal, lease, java.util.List.of(sink), schemas, record -> {
                            var normalized = journal.normalize(lease, record, schemas, baselines, source::includes);
                            try {
                                durability.retain(journal, lease);
                            } catch (JdbcJournal.Fenced fenced) {
                                throw fenced;
                            } catch (Exception unavailable) {
                                throw new FanoutDispatcher.JournalFailure(Phase.JOURNAL_STORAGE, unavailable);
                            }
                            return normalized;
                        },start==null?null:position->source.covers(start,position));
                    }catch(JdbcJournal.Fenced|SourceFailure|FanoutDispatcher.JournalFailure|InterruptedException global){throw global;}
                    catch(Exception targetFailure){
                        if(Sql.retryable(targetFailure)||target.product==TargetProduct.OCEANBASE&&OceanBaseProfile.retryable(targetFailure)){
                            String code=errorCode(targetFailure);
                            if(code.equals("TARGET_PREPARE_ERROR"))code="TARGET_CONNECTION_RETRY";
                            journal.retrying(lease,target.id,code);
                            if(!Objects.equals(subscription.errorCode,code))FailureDiagnostics.targetRetrying(target.id,code,targetFailure);
                            Thread.sleep(config.retryDelayMillis);
                            continue;
                        }
                        String code=errorCode(targetFailure);journal.pauseFailure(lease,target.id,code,preparation);FailureDiagnostics.targetPaused(target.id,code,targetFailure);continue;
                    }
                    int applied=dispatcher.drain(100);if(applied==0)Thread.sleep(config.pollIntervalMillis);
                }
            }catch(Throwable problem){if(active()&&!(problem instanceof InterruptedException))failure.compareAndSet(null,problem);}
            finally{if(sink!=null)try{sink.close();}catch(Exception ignored){/* Source/sink checkpoints resolve any uncertain business commit. */}}
        }
        @Override public void close(){
            // H2 can execute embedded file I/O on these threads. Interrupting one can close a
            // shared FileChannel while another target is committing. Stop cooperatively;
            // epoch/checkpoint fences resolve a target that is still in network I/O.
            closing=true;long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(5);
            for(Thread thread:threads)try{long remaining=deadline-System.nanoTime();if(remaining>0)thread.join(Math.max(1,TimeUnit.NANOSECONDS.toMillis(remaining)));}
            catch(InterruptedException interrupted){Thread.currentThread().interrupt();break;}
        }
    }

    private static String errorCode(Exception failure){if(failure instanceof SyncFailure)return ((SyncFailure)failure).code;if(failure instanceof SQLException)return io.github.rivomesh.Sql.targetErrorCode((SQLException)failure);String message=failure.getMessage();return message!=null&&message.matches("[A-Z][A-Z0-9_]{1,120}")?message:"TARGET_PREPARE_ERROR";}
    private static String journalLeaseCode(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof JdbcJournal.Busy) return "JOURNAL_BUSY";
            if (cause instanceof JdbcJournal.Fenced) return "JOURNAL_LEASE_LOST";
        }
        return null;
    }

    static boolean canRetry(Throwable failure, Phase phase, boolean localJournal) {
        if (Sql.retryable(failure)) return true;
        if (!localJournal || phase != Phase.JOURNAL_STORAGE && phase != Phase.JOURNAL_ACK) return false;
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (!(cause instanceof SQLException sql) || !sql.getClass().getName().startsWith("org.h2.")) continue;
            if (JdbcConnections.automaticServerTransition(sql)
                    || sql.getErrorCode() == org.h2.api.ErrorCode.LOCK_TIMEOUT_1
                    || sql.getErrorCode() == org.h2.api.ErrorCode.CONCURRENT_UPDATE_1
                    || sql.getErrorCode() == org.h2.api.ErrorCode.DATABASE_CALLED_AT_SHUTDOWN) return true;
        }
        return false;
    }

    private static boolean hasCapacityCause(Throwable failure){for(Throwable t=failure;t!=null;t=t.getCause())if(t instanceof JdbcJournal.Capacity)return true;return false;}
    static String sourceErrorCode(Throwable failure, Phase phase, String sourceType) {
        if ((phase == Phase.JOURNAL_STORAGE || phase == Phase.JOURNAL_ACK) && LocalJournalCheckpointRecovery.missingLob(failure))
            return LocalJournalCheckpointRecovery.DAMAGED;
        String code = sourceErrorCode(failure);
        if ("GAUSSDB".equals(sourceType) && phase.name().startsWith("SOURCE_")) {
            SQLException sql = Sql.sqlCause(failure);
            if (sql != null && "22021".equals(sql.getSQLState())) return "GAUSSDB_CDC_SOURCE_TEXT_NOT_UTF8";
        }
        if (phase == Phase.SOURCE_CONNECT) {
            SQLException sql = Sql.sqlCause(failure);
            if (sql != null) {
                String state = sql.getSQLState();
                if (state != null && state.matches("28[A-Z0-9]{3}")) return "SOURCE_AUTHENTICATION_FAILED";
                if ("ORACLE".equals(sourceType) && sql.getErrorCode() == 1017) return "SOURCE_AUTHENTICATION_FAILED";
                if ("SOURCE_FAILED".equals(code) || phase.name().equals(code)) {
                    if (sql instanceof java.sql.SQLTimeoutException || "HYT00".equals(state) || "HYT01".equals(state))
                        return "SOURCE_CONNECTION_TIMEOUT";
                    if ("57014".equals(state)) return "SOURCE_QUERY_INTERRUPTED";
                    if ("42501".equals(state)) return "SOURCE_CONNECTION_PERMISSION_DENIED";
                    if (state != null && state.matches("08[A-Z0-9]{3}")) return "SOURCE_CONNECTION_UNAVAILABLE";
                }
            }
        }
        return code;
    }

    static String sourceErrorCode(Throwable failure){
        String result="SOURCE_FAILED";
        for(Throwable t=failure;t!=null;t=t.getCause()){
            if(t instanceof SyncFailure sync)return sync.code;
            if(t instanceof SourceColumnFailure column)return column.getMessage();
            if(t.getMessage()!=null&&t.getMessage().matches("[A-Z][A-Z0-9_]{1,120}"))result=t.getMessage();
        }
        return result;
    }
    public static Map<String,Object> check(PipelineConfig config)throws Exception{
        Map<String,Object> result=new LinkedHashMap<>();
        var permissions = new FlowPermissionReview();
        List<TableSchema> tables;
        try(SourceAdapter source=PipelineSources.open(config,"check")){
            if (config.postgresHistoricalStart()) HistoricalStarts.require(source.type());
            tables = discoverForReview(source, permissions, false);
            if (source instanceof MongoSnapshotSource mongo) mongo.checkChangeStream();
            if (source instanceof RedisKeyValueSource redis) redis.checkRead();
            if (source instanceof HBaseSnapshotSource hbase) hbase.checkRead(tables);
            if (source instanceof OpenSearchSnapshotSource search) search.checkRead();
            if (source instanceof QdrantSnapshotSource vector) vector.checkRead();
            if (source instanceof ApacheAgeSnapshotSource graph) graph.checkRead();
            if (source instanceof ParquetSnapshotSource files) files.checkRead();
            if (PipelineFileSnapshots.selected(config)) PipelineFileSnapshots.checkSource(source, tables);
            if (source instanceof GaussDbCdcSource gauss) {
                if (config.gaussDbPostgresHistoricalStart()) gauss.position();
                else gauss.validateFailover(null,List.of());
                result.put("gaussDbCdcProfile",gauss.profile());
            }
            if(config.oracleHistoricalMessageProfile()&&source instanceof OracleCdcSource oracle){
                if(config.oracleHistoricalStart()){
                    result.put("oracleHistoricalStart",oracle.proveHistoricalStart().getPayload().get("scn"));
                }else if(tables.stream().allMatch(table->!table.keyless())){
                    result.put("oracleStartCut",oracle.prepareHistoricalStart());
                }
            }
            result.put("sourceTables",tables.size());
            List<Map<String,Object>> clickHousePlans=new ArrayList<>(),dorisPlans=new ArrayList<>();
            for (PipelineConfig.Target target : config.targets) {
                var analytical = AnalyticalTargets.find(target.productId());
                if (analytical == null) continue;
                var settings = config.analyticalSettings(target, "connection-check");
                var plans = analytical.engine() == TargetProduct.CLICKHOUSE ? clickHousePlans : dorisPlans;
                for (TableSchema table : tables) {
                    if (!settings.routing().includes(table)) continue;
                    var plan = analytical.provider().indexPlan(table, settings);
                    if (plan != null) plans.add(Map.of("target", target.id, "table", table.qualifiedName(), "plan", plan));
                }
            }
            if(!clickHousePlans.isEmpty())result.put("clickhouseIndexPlans",clickHousePlans);
            if(!dorisPlans.isEmpty())result.put("dorisIndexPlans",dorisPlans);
            List<Map<String,Object>> dmPlans=new ArrayList<>();for(PipelineConfig.Target target:config.targets)if(target.product==TargetProduct.DM)for(TableSchema table:tables)if(target.includes(table)){Map<String,Object> entry=new LinkedHashMap<>();entry.put("target",target.id);entry.put("table",table.qualifiedName());entry.put("columns",DmStorage.plan(table,target.dm.acknowledgeTextConversions));dmPlans.add(entry);}if(!dmPlans.isEmpty())result.put("dmStoragePlans",dmPlans);
            tableRoutes(config,tables,result);
            result.put("projectionPreview",ProjectionPreview.inspect(config.targets,tables));
            addIndexPreview(config,tables,result);
            for (PipelineConfig.Target target : config.targets) {
                if (target.product != TargetProduct.GBASE_8S) continue;
                for (TableSchema table : tables) {
                    if (target.includes(table)) Gbase8sProfile.validate(table,target.uniquePolicy);
                }
            }
            for(PipelineConfig.Target target:config.targets)if(target.product==TargetProduct.GBASE_8A)
                for(TableSchema table:tables)if(target.includes(table))Gbase8aMaterializer.validate(table);
            List<Map<String,Object>> hivePlans=new ArrayList<>();
            Map<String,Set<String>> hiveNames=new HashMap<>();
            for(PipelineConfig.Target target:config.targets)if(target.product==TargetProduct.HIVE){
                TableRouting routing=target.routing();
                for(TableSchema table:tables){
                    var route=routing.resolve(table);
                    if(route==null)continue;
                    String destination=(route.namespace()+"."+route.table()).toLowerCase(Locale.ROOT);
                    if(!hiveNames.computeIfAbsent(target.id,key->new HashSet<>()).add(destination))
                        throw new IllegalArgumentException("HIVE_IDENTIFIER_COLLISION");
                    Map<String,Object> entry=new LinkedHashMap<>();
                    entry.put("target",target.id);entry.put("table",table.qualifiedName());
                    entry.put("plan",HiveIndexPlan.plan(table,target.hive.acknowledgeIndexOmission));
                    entry.put("columnStorage",HiveRows.storage(table));hivePlans.add(entry);
                }
            }if(!hivePlans.isEmpty())result.put("hiveIndexPlans",hivePlans);
            if ("ORACLE".equals(source.type())) {
                for (PipelineConfig.Target target : config.targets) {
                    if (!target.product.mysqlDialect()) continue;
                    for (TableSchema table : tables) {
                        if (target.mappings.containsKey(table.database)) JdbcSink.validateOracleMysqlProjection(table);
                    }
                }
            }
            if ("POSTGRESQL".equals(source.type())) {
                for (PipelineConfig.Target target : config.targets) {
                    if (target.product.gaussFamily()) {
                        source.requireSeparateDatabase(PipelineConfig.driver(target.product), target.url, target.username, target.password);
                    }
                }
            }
            for (PipelineConfig.Target target : config.targets) {
                if (target.product == TargetProduct.SQLSERVER && "SQLSERVER".equals(source.type())
                        || target.product == TargetProduct.ORACLE && "ORACLE".equals(source.type())) {
                    source.requireSeparateDatabase(PipelineConfig.driver(target.product), target.url, target.username, target.password);
                }
            }
            Map<String,Object> gaussReview=GaussIndexReview.inspect(config.effectiveSourceType(),config.targets,tables);
            if(!gaussReview.isEmpty())result.put("gaussIndexReview",gaussReview);
            var distributedReview = GaussDistributionReview.inspectTargets(config.targets, tables);
            if (!distributedReview.isEmpty()) result.put("gaussDistributionReview", distributedReview);
        }
        List<String> products=new ArrayList<>();
        for(PipelineConfig.Target target:config.targets){
            Object profile;
            try {
                profile=switch(target.product){
                case GBASE_8A -> "GBase 8a "+Gbase8aMaterializer.check(config.gbase8aSettings(target,"connection-check"));
                case HIVE -> "Hive "+HiveMaterializer.check(config.hiveSettings(target,"connection-check"));
                case STARROCKS -> StarRocksSnapshotSink.check(target);
                case OPENSEARCH -> OpenSearchSnapshotSink.check(target, tables);
                case QDRANT -> QdrantSnapshotSink.check(target, tables);
                case APACHE_AGE -> ApacheAgeSnapshotSink.check(target, tables);
                case PARQUET -> ParquetSnapshotSink.check(target, tables);
                case PROVIDED_FILE -> PipelineFileSnapshots.checkTarget(target, tables);
                case MONGODB, REDIS -> checkStatefulTarget(config, target, tables);
                case DORIS -> "Doris "+AnalyticalTargets.probe(target.productId(),config.analyticalSettings(target,"connection-check"));
                case CLICKHOUSE -> target.productId()+" "+AnalyticalTargets.probe(target.productId(),config.analyticalSettings(target,"connection-check"));
                    default -> checkTarget(config, target, tables, permissions);
                };
            } catch (IllegalStateException blocked) {
                if (target.product != TargetProduct.GAUSSDB
                        || !GaussTargetProfile.DISTRIBUTED_WRITE_UNQUALIFIED.equals(blocked.getMessage())) throw blocked;
                profile = blocked.getMessage();
            }
            products.add(target.id+": "+profile);
        }
        result.put("targets",products);
        if ("EXTERNAL".equals(config.journal.mode))
            result.put("journal",JdbcJournal.inspectExternal(config.journalSettings()));
        if (permissions.present()) result.put("permissionReview", permissions.view());
        return result;
    }

    public static Map<String,Object> previewProjection(PipelineConfig config)throws Exception{
        return previewProjection(config,false);
    }

    public static Map<String,Object> previewProjection(PipelineConfig config,boolean checkDraft)throws Exception{
        String failureScope="SOURCE_RESOURCE";
        try(SourceAdapter source=PipelineSources.open(config,"check")){
            var permissions = new FlowPermissionReview();
            List<TableSchema> tables = discoverForReview(source, permissions, true);
            if (checkDraft && source instanceof MongoSnapshotSource mongo) mongo.checkChangeStream();
            failureScope="MAPPING";
            tableRoutes(config,tables,null);
            var projection = ProjectionPreview.inspect(config.targets,tables);
            if(checkDraft)previewDraftChecks(config,source,tables,permissions,projection);
            if (permissions.present()) projection.put("permissionReview", permissions.view());
            var gaussReview=GaussIndexReview.inspect(config.effectiveSourceType(),config.targets,tables);
            if(!gaussReview.isEmpty())projection.put("gaussIndexReview",gaussReview);
            var distributedReview = GaussDistributionReview.inspectTargets(config.targets, tables);
            if(!distributedReview.isEmpty())projection.put("gaussDistributionReview",distributedReview);
            return projection;
        } catch (Exception failure) {
            if (!checkDraft || failure instanceof InterruptedException) throw failure;
            var checks=new ArrayList<DraftCheck>();
            String object = failure instanceof GaussDbCdcSource.TableProfileFailure table ? table.table : null;
            checks.add(new DraftCheck(config.effectiveSourceType(),failureScope,"BLOCKED",sourceErrorCode(failure),object,null));
            for(PipelineConfig.Target target:config.targets)
                checks.add(new DraftCheck(target.id, draftTargetScope(target), "UNCONFIRMED","WIZARD_PREREQUISITE_PENDING",null,null));
            return Map.of("wizardChecks",checks);
        }
    }

    private record DraftCheck(String id,String scope,String state,String code,String object,String remedy) {}

    private static String draftTargetScope(PipelineConfig.Target target){
        return target.product.messaging()?"DESTINATION_RESOURCE":target.reuseBusinessStructure()
                ?"DESTINATION_STRUCTURE":"DESTINATION_PRIVILEGES";
    }

    private static DraftCheck permissionDraftCheck(String id,String scope,FlowPermissionReview.Check check){
        return new DraftCheck(id,scope,check.state().name(),check.evidence(),check.object(),check.remedy());
    }

    private static final Set<String> MESSAGE_DRAFT_SOURCES=Set.of("KAFKA","REDIS_STREAMS","NATS_JETSTREAM","PULSAR","ROCKETMQ",
            "RABBITMQ_QUEUE","RABBITMQ_STREAM","ACTIVEMQ_ARTEMIS","ACTIVEMQ_CLASSIC","EMQX","IBM_MQ");
    private static final Set<TargetProduct> DRAFT_PERMISSION_TARGETS=Set.of(TargetProduct.POSTGRESQL,TargetProduct.MYSQL,
            TargetProduct.OPENGAUSS,TargetProduct.GAUSSDB,TargetProduct.KINGBASE,TargetProduct.GBASE_8C,TargetProduct.OCEANBASE,
            TargetProduct.SQLSERVER,TargetProduct.ORACLE,TargetProduct.POLARDB,TargetProduct.MARIADB,
            TargetProduct.PERCONA_SERVER,TargetProduct.TIDB);

    private static void previewDraftChecks(PipelineConfig config,SourceAdapter source,List<TableSchema> tables,
                                           FlowPermissionReview permissions,Map<String,Object> projection)throws InterruptedException{
        var checks=new ArrayList<DraftCheck>();
        String type=source.type();
        if (MESSAGE_DRAFT_SOURCES.contains(type)) {
            try {
                if(Set.of("KAFKA","REDIS_STREAMS","NATS_JETSTREAM","PULSAR","ROCKETMQ").contains(type))
                    source.validateFailover(null,List.of());
                checks.add(new DraftCheck(type,"SOURCE_RESOURCE","OBSERVED","WIZARD_RESOURCE_OBSERVED",null,null));
            }catch(InterruptedException interrupted){
                throw interrupted;
            }catch(Exception failure){
                checks.add(new DraftCheck(type,"SOURCE_RESOURCE","BLOCKED",sourceErrorCode(failure),null,null));
            }
        }else if (source instanceof RedisKeyValueSource redis) {
            try {
                redis.checkRead();
                checks.add(new DraftCheck(type,"SOURCE_RESOURCE","OBSERVED","WIZARD_RESOURCE_OBSERVED",null,null));
            } catch (SyncFailure failure) {
                checks.add(new DraftCheck(type,"SOURCE_RESOURCE","BLOCKED",failure.code,null,null));
            }
        }else if (source instanceof ParquetSnapshotSource || PipelineFileSnapshots.selected(config)) {
            try {
                if (source instanceof ParquetSnapshotSource files) files.checkRead();
                else PipelineFileSnapshots.checkSource(source, tables);
                checks.add(new DraftCheck(type,"SOURCE_RESOURCE","OBSERVED","WIZARD_RESOURCE_OBSERVED",null,null));
            } catch (InterruptedException interrupted) {
                throw interrupted;
            } catch (Exception failure) {
                checks.add(new DraftCheck(type,"SOURCE_RESOURCE","BLOCKED",sourceErrorCode(failure),null,null));
            }
        }else if (source instanceof ApacheAgeSnapshotSource graph) {
            try {
                graph.checkRead();
                checks.add(new DraftCheck(type,"SOURCE_RESOURCE","OBSERVED","WIZARD_RESOURCE_OBSERVED",null,null));
            } catch (InterruptedException interrupted) {
                throw interrupted;
            } catch (Exception failure) {
                checks.add(new DraftCheck(type,"SOURCE_RESOURCE","BLOCKED",sourceErrorCode(failure),null,null));
            }
        }else if (source instanceof QdrantSnapshotSource vector) {
            try {
                vector.checkRead();
                checks.add(new DraftCheck(type,"SOURCE_RESOURCE","OBSERVED","WIZARD_RESOURCE_OBSERVED",null,null));
            } catch (InterruptedException interrupted) {
                throw interrupted;
            } catch (Exception failure) {
                checks.add(new DraftCheck(type,"SOURCE_RESOURCE","BLOCKED",sourceErrorCode(failure),null,null));
            }
        }else if (source instanceof OpenSearchSnapshotSource search) {
            try {
                search.checkRead();
                checks.add(new DraftCheck(type,"SOURCE_RESOURCE","OBSERVED","WIZARD_RESOURCE_OBSERVED",null,null));
            } catch (InterruptedException interrupted) {
                throw interrupted;
            } catch (Exception failure) {
                checks.add(new DraftCheck(type,"SOURCE_RESOURCE","BLOCKED",sourceErrorCode(failure),null,null));
            }
        }else if (source instanceof HBaseSnapshotSource hbase) {
            try {
                hbase.checkRead(tables);
                checks.add(new DraftCheck(type,"SOURCE_RESOURCE","OBSERVED","WIZARD_RESOURCE_OBSERVED",null,null));
            } catch (InterruptedException interrupted) {
                throw interrupted;
            } catch (Exception failure) {
                checks.add(new DraftCheck(type,"SOURCE_RESOURCE","BLOCKED",sourceErrorCode(failure),null,null));
            }
        }else if (source instanceof MongoSnapshotSource && !config.onlySnapshots()) {
            checks.add(new DraftCheck(type,"SOURCE_RESOURCE","OBSERVED","WIZARD_RESOURCE_OBSERVED",null,null));
        }else checks.add(permissionDraftCheck(type,"SOURCE_PRIVILEGES",permissions.draftSummary(null)));
        for(PipelineConfig.Target target:config.targets){
            String scope=draftTargetScope(target);
            if (target.providedAnalytical()) {
                try {
                    AnalyticalTargets.probe(target.productId(),config.analyticalSettings(target,"connection-check"));
                    checks.add(new DraftCheck(target.id,scope,"OBSERVED","WIZARD_CHECK_OBSERVED",null,null));
                } catch (InterruptedException interrupted) {
                    throw interrupted;
                } catch (Exception failure) {
                    checks.add(new DraftCheck(target.id,scope,"BLOCKED",sourceErrorCode(failure),null,null));
                }
                continue;
            }
            if (target.product == TargetProduct.STARROCKS || StatefulTargets.supports(target.productId()) || target.product == TargetProduct.OPENSEARCH || target.product == TargetProduct.QDRANT || target.product == TargetProduct.APACHE_AGE || target.product == TargetProduct.PARQUET || target.providedFile()) {
                try {
                    if (StatefulTargets.supports(target.productId())) checkStatefulTarget(config, target, tables);
                    else if (target.product == TargetProduct.OPENSEARCH) OpenSearchSnapshotSink.check(target, tables);
                    else if (target.product == TargetProduct.QDRANT) QdrantSnapshotSink.check(target, tables);
                    else if (target.product == TargetProduct.APACHE_AGE) ApacheAgeSnapshotSink.check(target, tables);
                    else if (target.product == TargetProduct.PARQUET) ParquetSnapshotSink.check(target, tables);
                    else if (target.providedFile()) PipelineFileSnapshots.checkTarget(target, tables);
                    else StarRocksSnapshotSink.check(target);
                    checks.add(new DraftCheck(target.id,scope,"OBSERVED","WIZARD_CHECK_OBSERVED",null,null));
                } catch (InterruptedException interrupted) {
                    throw interrupted;
                } catch (Exception failure) {
                    checks.add(new DraftCheck(target.id,scope,"BLOCKED",sourceErrorCode(failure),null,null));
                }
                continue;
            }
            if(!target.product.messaging()&&!target.reuseBusinessStructure()&&!DRAFT_PERMISSION_TARGETS.contains(target.product)){
                checks.add(new DraftCheck(target.id,scope,"UNCONFIRMED","WIZARD_TARGET_CHECK_UNAVAILABLE",null,null));
                continue;
            }
            try {
                checkTarget(config,target,tables,permissions);
                if(target.product.messaging()||target.reuseBusinessStructure())
                    checks.add(new DraftCheck(target.id,scope,"OBSERVED","WIZARD_CHECK_OBSERVED",null,null));
                if(!target.product.messaging())
                    checks.add(permissionDraftCheck(target.id,"DESTINATION_PRIVILEGES",permissions.draftSummary(target.id)));
            }catch(InterruptedException interrupted){
                throw interrupted;
            }catch(Exception failure){
                String code=sourceErrorCode(failure);
                checks.add(new DraftCheck(target.id,scope,"BLOCKED","SOURCE_FAILED".equals(code)
                        ?"WIZARD_DESTINATION_CHECK_FAILED":code,null,null));
            }
        }
        projection.put("wizardChecks",checks);
    }

    private static List<TableSchema> discoverForReview(SourceAdapter source, FlowPermissionReview permissions,
                                                       boolean projectionOnly) throws Exception {
        if (source instanceof MysqlCdcSource mysql) return mysql.discoverWithPermissions(permissions);
        if (source instanceof PostgresqlCdcSource postgres) return postgres.discoverWithPermissions(
                permissions==null?null:(connection,tables,publication,slot)->permissions.postgresSource(connection,tables,
                        publication,slot==null?null:new FlowPermissionReview.PostgresSlotScope(
                                slot.database(),slot.slot(),slot.lsn(),slot.failover(),slot.matchingIdentity())));
        if (source instanceof SqlServerCdcSource sqlServer) return sqlServer.discoverWithPermissions(permissions);
        if (source instanceof OracleCdcSource oracle) return oracle.discoverWithPermissions(permissions, projectionOnly);
        return source.discover();
    }

    /** The same resolver checks discovery before delivery and supplies the operator's preview. */
    private static void tableRoutes(PipelineConfig config,Collection<TableSchema> tables,Map<String,Object> preview){
        List<Map<String,Object>> routes=new ArrayList<>();
        int remainingBytes=24*1024;
        for(PipelineConfig.Target target:config.targets){
            if(target.tableRoutes.isEmpty())continue;
            TableRouting routing=target.routing();
            routing.verify(tables);
            if(preview==null||Boolean.TRUE.equals(preview.get("tableRoutesTruncated")))continue;
            for(TableSchema source:tables){
                var destination=routing.resolve(source);
                if(destination==null)continue;
                var row=new LinkedHashMap<String,Object>(Map.of("target",target.id,"sourceDatabase",source.database,"sourceTable",source.name,
                        "targetNamespace",destination.namespace(),"targetTable",destination.table()));
                var layout=routing.shards(source);
                if(layout!=null){
                    row.put("shardKey",layout.key());
                    row.put("shardCount",layout.partitions().size());
                    row.put("partitions",layout.partitions());
                }
                var bucket=routing.bucket(source);
                if(bucket!=null){
                    row.put("shardKey",bucket.key());
                    row.put("shardCount",bucket.count());
                    row.put("shardBucket",bucket.bucket());
                }
                int size=Codec.encode(row).getBytes(StandardCharsets.UTF_8).length+1;
                if(routes.size()==100||size>remainingBytes){preview.put("tableRoutesTruncated",true);break;}
                routes.add(row);
                remainingBytes-=size;
            }
        }
        if(preview!=null&&!routes.isEmpty())preview.put("tableRoutes",routes);
    }

    private static Object checkTarget(PipelineConfig config, PipelineConfig.Target target, List<TableSchema> tables,
                                      FlowPermissionReview permissions) throws Exception {
        if(target.product.messaging()){
            if("KAFKA".equals(config.effectiveSourceType()))KafkaRawSink.check(config,target);
            else MessagePublishers.check(target);
            return target.productId();
        }
        try(Connection c=JdbcConnections.open(PipelineConfig.driver(target.product),target.url,target.username,target.password)){
            if(target.tableRoutes.stream().anyMatch(TableRouting.Rule::sharded)
                    &&c.getMetaData().getDatabaseMajorVersion()<17)
                throw new IllegalStateException("HASH_SHARD_POSTGRES_VERSION_REQUIRED");
            Object connectionProfile=switch(target.product){
                case OCEANBASE -> {
                    Map<String,String> profile=OceanBaseProfile.check(c);
                    if("ORACLE".equals(config.effectiveSourceType()))OceanBaseProfile.requireOracleCollation(c);
                    if(target.effectiveSyncMode()==PipelineConfig.SyncMode.INCREMENTAL_ONLY)
                        JdbcSink.requireOceanBaseBaseline(c);
                    yield profile;
                }
                case GBASE_8C -> Gbase8cProfile.check(c);
                case GREENPLUM, CLOUDBERRY -> AnalyticalJdbcProfile.requireWritableCoordinator(c, target.product);
                case SQLSERVER -> SqlServerSinkProfile.check(c);
                case GBASE_8S -> Gbase8sProfile.check(c,target.metadataSchema);
                case ORACLE -> {
                    var profile=OracleSinkProfile.check(c);
                    OracleSinkProfile.requireSchema(c,target.metadataSchema);
                    for(String schema:target.mappings.values())OracleSinkProfile.requireSchema(c,schema);
                    if(target.effectiveSyncMode()==PipelineConfig.SyncMode.INCREMENTAL_ONLY)
                        JdbcSink.requireOracleBaseline(c);
                    yield profile;
                }
                case POSTGRESQL -> target.providedJdbc()
                        ? target.productId() + " " + target.jdbcPolicy().entry().provider().inspect(c).version()
                        : c.getMetaData().getDatabaseProductName();
                case GAUSS -> "ORACLE".equals(config.effectiveSourceType())
                        ?OpenGaussOracleProfile.check(c):c.getMetaData().getDatabaseProductName();
                case OPENGAUSS -> {
                    var identity = GaussTargetProfile.check(c,target.product);
                    if ("ORACLE".equals(config.effectiveSourceType())) OpenGaussOracleProfile.check(c);
                    yield identity;
                }
                case GAUSSDB -> GaussTargetProfile.check(c, target.product);
                case POLARDB -> {
                    String version = MysqlVariantProfile.verify(c, target.product);
                    MysqlVariantProfile.requirePolarDbPrimary(c);
                    yield version;
                }
                case MARIADB, PERCONA_SERVER, TIDB -> MysqlVariantProfile.verify(c, target.product);
                case KINGBASE -> KingbaseProfile.check(c);
                case IBM_DB2 -> Db2Profile.check(c);
                case DM -> {
                    var profile=DmProfile.check(c);
                    if(target.effectiveSyncMode()==PipelineConfig.SyncMode.INCREMENTAL_ONLY)
                        JdbcSink.requireDmBaseline(c);
                    yield profile;
                }
                default -> c.getMetaData().getDatabaseProductName();
            };
            if(target.effectiveSyncMode()==PipelineConfig.SyncMode.INCREMENTAL_ONLY&&target.product==TargetProduct.GAUSS)
                JdbcSink.requireOpenGaussBaseline(c);
            JdbcSink.checkReceiptLayout(c,config.targetSettings(target,null));
            if (target.reuseBusinessStructure())
                JdbcSink.checkExistingBusinessStructure(c, config.targetSettings(target, "structure-check"), tables);
            if (target.product == TargetProduct.POSTGRESQL) permissions.postgresDestination(c, target, tables);
            if (target.product == TargetProduct.OPENGAUSS) permissions.openGaussDestination(c, target, tables);
            if (target.product == TargetProduct.KINGBASE) permissions.kingbaseDestination(c, target, tables);
            if (target.product == TargetProduct.GBASE_8C) permissions.gbase8cDestination(c, target, tables);
            if (target.product == TargetProduct.SQLSERVER) permissions.sqlServerDestination(c, target, tables);
            if (target.product == TargetProduct.MYSQL || target.product.mysqlVariant()) permissions.mysqlDestination(c, target, tables);
            if (target.product == TargetProduct.OCEANBASE) permissions.oceanBaseDestination(c, target, tables);
            if (target.product == TargetProduct.ORACLE) permissions.oracleDestination(c, target, tables);
            return connectionProfile;
        }
    }
    private static String checkStatefulTarget(PipelineConfig config, PipelineConfig.Target target,
                                              List<TableSchema> tables) throws Exception {
        var settings = config.statefulSettings(target, "connection-check");
        String product = target.productId();
        for (var table : tables) if (target.includes(table)) StatefulTargets.validateTable(product, settings, table);
        return StatefulTargets.probe(product, settings);
    }

    private static void addIndexPreview(PipelineConfig config,List<TableSchema> tables,Map<String,Object> result) {
        List<Map<String,Object>> preview=new ArrayList<>();
        final int previewLimit=100;
        int remainingBytes=32*1024;
        targets: for(PipelineConfig.Target target:config.targets) {
            if(target.reuseBusinessStructure()||target.product.gaussFamily()||!target.product.jdbcSink())continue;
            TableRouting routing=target.routing();
            for(TableSchema table:tables) {
                if(!routing.includes(table))continue;
                for(IndexPolicy.Decision decision:IndexPolicy.plan(table,target.product,target.uniquePolicy)) {
                    Map<String,Object> entry=Map.of("target",target.id,"table",table.qualifiedName(),"sourceIndex",Objects.toString(decision.sourceName,""),
                            "action",decision.action,"unique",decision.unique,"reason",decision.reason);
                    int size=Codec.encode(entry).getBytes(StandardCharsets.UTF_8).length+1;
                    if(preview.size()==previewLimit||size>remainingBytes) {
                        result.put("indexPlansTruncated",true);
                        break targets;
                    }
                    preview.add(entry);
                    remainingBytes-=size;
                }
            }
        }
        if(!preview.isEmpty())result.put("indexPlans",preview);
    }

    void requestStop() { stopped = true; }

    @Override public void close(){requestStop();SourceAdapter.Stream stream=activeStream;if(stream!=null)try{stream.close();}catch(Exception ignored){/* persisted source position remains unchanged */}}
}
