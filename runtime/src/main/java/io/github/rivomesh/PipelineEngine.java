package io.github.rivomesh;

import io.github.rivomesh.api.EmbeddedStorage;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.api.SlotCaptureSource;
import io.github.rivomesh.api.SourceDiagnostic;
import io.github.rivomesh.api.JdbcEndpointProfile.Purpose;
import io.github.rivomesh.cdc.*;
import io.github.rivomesh.cdc.routing.DatasetSources;
import io.github.rivomesh.cdc.PipelineFailure.Phase;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;

/** Runs one source order with restartable snapshot artifacts and independent target transactions. */
public final class PipelineEngine implements AutoCloseable {
    private final PipelineConfig config;
    private final Map<String,DatasetSources.Factory> datasetReaders;
    private final JournalDurability durability;
    private final FidelityPlan.Reference pinned;
    private volatile FidelityPlan livePlan;

    private void bindPlan(FidelityPlan plan) {
        pinned.verify(plan);
        livePlan = plan;
    }
    private final java.util.function.Supplier<List<FidelityPlan.Input>> inspection;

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
        this(config, durability, null);
    }

    PipelineEngine(PipelineConfig config, JournalDurability durability,
                   java.util.function.Supplier<List<FidelityPlan.Input>> inspection) {
        this(config,durability,inspection,Map.of());
    }

    /** Embedded hosts resolve each source via their existing credential and authorization boundary. */
    public static PipelineEngine forDataset(PipelineConfig config, JournalDurability durability,
                                            Map<String,DatasetSources.Factory> sources) {
        return new PipelineEngine(config,durability,null,Map.copyOf(sources));
    }

    private SourceAdapter openSource(String generation) throws Exception {
        return datasetReaders.isEmpty() ? PipelineSources.open(config,generation)
                : new DatasetSources(config,datasetReaders,generation);
    }

    private PipelineEngine(PipelineConfig config, JournalDurability durability,
                           java.util.function.Supplier<List<FidelityPlan.Input>> inspection,
                           Map<String,DatasetSources.Factory> readers) {
        config.validate();
        datasetReaders = readers;
        boolean grouped = config.datasetRouting != null && config.datasetRouting.grouped();
        boolean managed = !config.datasetReaders.isEmpty();
        if (grouped != (managed || !readers.isEmpty()) || (managed && !readers.isEmpty()))
            throw new IllegalArgumentException("ROUTE_SOURCE_GROUP_REQUIRED");
        pinned = config.fidelityPlan;
        this.inspection = inspection;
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
    private void verifyReference() {
        if (!Objects.equals(pinned, config.fidelityPlan)) throw new IllegalStateException("FIDELITY_PLAN_CHANGED");
    }

    private void verifyFidelity() throws Exception {
        verifyReference();
        if (pinned == null) return;
        if (inspection == null) {
            var inspectors = TargetPreflightReviews.inspectors(config);
            PipelineFidelity.requireInspectors(inspectors);
            try (var source = openSource("check")) {
                var tables = discoverForReview(source,null,true);
                bindPlan(PipelineFidelity.inspect(config,tables,source,inspectors));
            }
            return;
        }
        var expected = new HashMap<String, String>();
        for (var target : config.targets) expected.put(target.id, target.productId());
        var inputs = List.copyOf(inspection.get());
        for (var input : inputs) {
            if (!input.source().product().equals(config.effectiveSourceType())
                    || !input.target().product().equals(expected.get(input.route().targetId())))
                throw new IllegalStateException("FIDELITY_SCOPE_MISMATCH");
        }
        bindPlan(FidelityPlan.inspect(expected.keySet(), inputs));
    }

    public void run()throws Exception{
        verifyFidelity();
        if (config.publicationHistoryFromFirstSend || config.publicationOwnershipGrant != null)
            PublicationReceiptProtocol.require().validateHistoryGrant(config.publicationHistoryFromFirstSend,
                    config.publicationOwnershipGrant);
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
                        && !checkpointRecoveryAttempted && config.supportsLocalCheckpointRepair()) {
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
        boundary.requireReceipt(JdbcSink.readExistingCheckpoint(config.targetSettings(config.targets.getFirst(), boundary.generation())));
        try (var source = openSource(boundary.generation())) {
            if (source instanceof SlotCaptureSource slot)
                return slot.confirmJournalRecoveryPosition(boundary.baseline(), boundary.transactionId());
            throw new IllegalStateException(LocalJournalCheckpointRecovery.UNVERIFIED);
        }
    }
    private JdbcJournal.Settings runtimeJournalSettings(){
        return config.publicationHistoryFromFirstSend?config.existingJournalSettings():config.journalSettings();
    }
    private void checkSourceEndpoints(JdbcJournal journal) throws Exception {
        SourceAdapter probe;
        try { probe = openSource("probe"); }
        catch (Exception failure) { throw new PipelineFailure(Phase.SOURCE_CONNECT, failure); }
        try (SourceAdapter source = probe) {
            journal.requireSeparateSource(source);
            for (var target : config.targets) {
                if (JdbcSink.requiresOpenedDestinationIdentity(target.productId(), source))
                    JdbcSink.checkSeparateSource(config.targetSettings(target, "connection-check"), source);
            }
        }
    }

    private boolean runOwner()throws Exception{
        ScheduledExecutorService scheduler=Executors.newSingleThreadScheduledExecutor(r->{Thread t=new Thread(r,"v3-journal-heartbeat");t.setDaemon(true);return t;});
        JdbcJournal.Settings storage=runtimeJournalSettings();
        try(JdbcJournal journal=new JdbcJournal(storage)){
            boolean streaming=!config.onlySnapshots();
            String owner=config.nodeId.substring(0,Math.min(118,config.nodeId.length()))
                    +"-"+UUID.randomUUID().toString().substring(0,8);
            // A provider driver may reach the source database even when its JDBC URL differs.
            if (storage.providerProduct != null) checkSourceEndpoints(journal);
            if(!streaming&&journal.snapshotPipelineComplete(config.fingerprint(),config.subscribers())){
                finishSnapshotCleanup(journal,owner);
                return true;
            }
            // Check physical identity before any journal DDL can enter the source binlog.
            if (storage.providerProduct == null) checkSourceEndpoints(journal);
            String fingerprint=config.fingerprint();
            verifyFidelity();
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
                SlotCaptureSource slot = source instanceof SlotCaptureSource configuredSlot ? configuredSlot : null;
                if (slot != null) {
                    var approved = SourceCaptureRecovery.approvedRecovery(config, journal);
                    if (approved != null) slot.loadApprovedRecovery(captured == null, approved);
                }
                List<SourcePosition> dependencies=journal.dependencies();
                phase=Phase.SOURCE_CONNECT;
                if (streaming && source instanceof io.github.rivomesh.api.ReplicationProfile.BoundCapture bound) {
                    if (captured != null) bound.validateCheckpoint(captured);
                    dependencies.forEach(bound::validateCheckpoint);
                }
                if (streaming && slot != null && captured != null) slot.validateWorkerResume(captured,dependencies);
                else source.validateFailover(captured,dependencies);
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
                var historicalProfile = config.configuredSourceHistoricalStart()
                        ? HistoricalStarts.require(source.type()) : null;
                var flatHistorical = config.flatHistoricalStart();
                boolean historical=flatHistorical!=null
                        ||historicalProfile!=null||slot!=null;
                boolean slotSnapshot = slot != null && slot.snapshotBaseline() != SlotCaptureSource.SnapshotBaseline.NONE;
                SourcePosition headBeforeDiscovery=null;
                if(flatHistorical!=null&&captured==null){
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
                boolean replay = slot != null && captured != null && slot.canReplayStructure();
                List<TableSchema> discovered = slot != null && !replay
                        ? source.discover() : source.discoverForReplay(existing, journal::snapshot);
                io.github.rivomesh.platform.ReplicationDirectory.validateTask(config, discovered, source);
                if (replay) existing = existing.stream().filter(slot::retainedTable).toList();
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
                if (pinned != null && inspection == null)
                    bindPlan(PipelineFidelity.inspect(config,discovered,source,TargetPreflightReviews.inspectors(config)));
                SourcePosition historicalStart=null;
                Map<String,SourcePosition> historicalStarts=Map.of();
                if(historical&&captured==null){
                    phase=Phase.SOURCE_READ;
                    if(historicalProfile!=null)historicalStart=historicalProfile.prove(source);
                    else if(slot!=null)historicalStart=slot.position();
                    else historicalStart=flatHistorical.provider().prove(source,flatHistorical.value(),headBeforeDiscovery);
                }
                phase=Phase.JOURNAL_STORAGE;
                for(TableSchema table:schemas.values())journal.saveSchema(lease,table);
                if (historical) {
                    if (captured == null && slotSnapshot) {
                        phase = Phase.SOURCE_SNAPSHOT;
                        prepareSlotSnapshot(journal, lease, slot, historicalStart, schemas.values(), heartbeat);
                        phase = Phase.JOURNAL_STORAGE;
                    }
                    if (slot != null && slot.baselineIsPartOfTaskIdentity()) {
                        // This start is part of the journal fingerprint. Relational targets use
                        // the baseline receipt, with no separate publication-start checkpoint.
                        if (!slotSnapshot) historicalStart = slot.configuredStart();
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
                if (streaming && SourceDdlRecovery.hasProfile(source.type())) {
                    phase=Phase.JOURNAL_STORAGE;
                    SourceDdlRecovery.restore(config, journal, source, captured, sourceGeneration);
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
                                var timing = CdcPhaseEvent.start(config.pipelineId);
                                long sequence = journal.append(lease,transaction,reserve);
                                CdcPhaseEvent.finishAppend(timing, lease.epoch, sequence, transaction.sourceCommittedAt);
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
                            if(slotSnapshot){
                                throw new IllegalStateException(slot.missingSnapshotCode());
                            }else if(historical){
                                snapshot=journal.beginSnapshot(lease,"source",table,historicalStart);
                                journal.finishSnapshot(lease,snapshot);
                            }else{
                                phase=Phase.SOURCE_SNAPSHOT;
                                snapshotStage("SNAPSHOT_STARTED", table, null);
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
                                snapshotStage("SNAPSHOT_COMPLETE", table, snapshot.rows);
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
                    try{journal.failPipeline(lease,sourceErrorCode(failure,failedPhase,config.effectiveSourceType()),
                            failedPhase,failure);}catch(JdbcJournal.Fenced ignored){/* a newer owner/control already decided */}catch(Exception save){failure.addSuppressed(save);}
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
        return new LeasedSource(openSource(generation), generation);
    }

    private void prepareSlotSnapshot(JdbcJournal journal, Journal.Lease lease, SlotCaptureSource source,
                                      SourcePosition cut, Collection<TableSchema> tables,
                                      AtomicReference<Throwable> heartbeat) throws Exception {
        // position() has validated the start before any snapshot data can be saved.
        boolean replace = source.snapshotBaseline() == SlotCaptureSource.SnapshotBaseline.REPLACE_UNPUBLISHED;
        for (TableSchema table : tables) {
            check(heartbeat, null);
            var completed = journal.snapshot("source", table.id);
            if (completed != null && "COMPLETE".equals(completed.state)) {
                if (cut.equals(completed.baseline)) continue;
                if (!replace) throw new IllegalStateException("TARGET_START_POSITION_CHANGED");
            }
            snapshotStage("SNAPSHOT_STARTED", table, null);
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
                snapshotStage("SNAPSHOT_COMPLETE", table, snapshot.rows);
            }
        }
        source.verifySnapshotCut();
    }

    private static void snapshotStage(String stage, TableSchema table, Long rows) {
        String reference = Codec.sha256(table.id);
        System.err.println("PIPELINE_STAGE " + stage + " " + reference + (rows == null ? "" : " " + rows));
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
                if (config.datasetRouting != null) {
                    if (!starts.isEmpty()) throw new IllegalStateException("ROUTE_START_UNSUPPORTED");
                    var projection = config.datasetRouting.compile(config, schemas.values());
                    var worker = new Thread(() -> runDataset(journal, lease, generation, source, heartbeat,
                            capture, schemas, snapshots, baselines, projection), "rivomesh-dataset");
                    worker.setDaemon(true);
                    threads.add(worker);
                    worker.start();
                    return;
                }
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
            verifyReference();
            try{if(capture!=null)capture.check();}catch(Exception problemAtSource){throw new SourceFailure(problemAtSource);}
        }
        private SinkAdapter open(PipelineConfig.Target target, String generation, JdbcJournal journal,
                                 Journal.Lease lease, long acknowledged, SourceAdapter source) throws Exception {
            if (target.product.jdbcSink() && !target.product.usesProductSessionWriter()
                    && !JdbcSink.requiresOpenedDestinationIdentity(target.productId(), source)) {
                var settings = config.targetSettings(target,generation);
                source.requireSeparateDatabase(settings.driver,settings.url,settings.username,settings.password);
            }
            return PipelineSinks.open(config,target,generation,journal,lease,acknowledged,source,livePlan);
        }

        void runDataset(JdbcJournal journal, Journal.Lease lease, String generation, SourceAdapter source,
                        AtomicReference<Throwable> heartbeat, SourceAdapter.Stream capture, Map<String,TableSchema> schemas,
                        Map<String,Journal.SnapshotState> snapshots, Map<String,SourcePosition> baselines,
                        io.github.rivomesh.cdc.routing.DatasetProjection projection) {
            try {
                while (active()) {
                    healthy(heartbeat, capture);
                    var subscriptions = journal.subscriptions();
                    if (config.onlySnapshots() && subscriptions.stream().anyMatch(sub -> Journal.SNAPSHOT_DONE.equals(sub.state))) {
                        // The first completion is durable only after every writer and every manifest was acknowledged.
                        for (var sub : subscriptions) {
                            if ("RUNNING".equals(sub.state)) journal.completeSnapshotDelivery(lease, sub.id, snapshots.size());
                        }
                        if (subscriptions.stream().allMatch(sub -> Journal.SNAPSHOT_DONE.equals(sub.state))) return;
                    }
                    if (subscriptions.stream().anyMatch(sub -> !"RUNNING".equals(sub.state))) {
                        Thread.sleep(config.pollIntervalMillis);
                        continue;
                    }
                    var sinks = new LinkedHashMap<String,SinkAdapter>();
                    try {
                        for (var target : config.targets) {
                            var sub = subscriptions.stream().filter(s -> target.id.equals(s.id)).findFirst().orElseThrow();
                            sinks.put(target.id, open(target, generation, journal, lease, sub.acknowledged, source));
                        }
                        var group = new io.github.rivomesh.cdc.routing.DatasetDispatcher(projection, journal, lease,
                                sinks, () -> healthy(heartbeat, capture));
                        group.snapshot(snapshots);
                        if (config.onlySnapshots()) {
                            for (String id : sinks.keySet()) journal.completeSnapshotDelivery(lease, id, snapshots.size());
                            return;
                        }
                        var normalize = FanoutDispatcher.sourceTransformer(record -> {
                            var normalized = group.normalize(record, schemas, baselines, source::includes);
                            durability.retain(journal, lease);
                            return normalized;
                        });
                        while (active()) {
                            if (group.drain(100, normalize) == 0) Thread.sleep(config.pollIntervalMillis);
                        }
                    } catch (Journal.LeaseLost | SourceFailure | InterruptedException | FanoutDispatcher.NormalizationFailure fatal) {
                        throw fatal;
                    } catch (Exception problem) {
                        if (Sql.retryable(problem)) {
                            Thread.sleep(config.retryDelayMillis);
                        } else {
                            for (var sub : subscriptions) journal.pause(lease, sub.id, errorCode(problem));
                        }
                    } finally {
                        for (var sink : sinks.values()) try { sink.close(); }
                        catch (Exception closeFailure) { if (active()) failure.compareAndSet(null, closeFailure); }
                    }
                }
            } catch (Throwable problem) {
                if (active() && !(problem instanceof InterruptedException)) failure.compareAndSet(null, problem);
            }
        }

        void runTarget(PipelineConfig.Target target,JdbcJournal journal,Journal.Lease lease,String generation,SourceAdapter source,
                       AtomicReference<Throwable> heartbeat,SourceAdapter.Stream capture,Map<String,TableSchema> schemas,
                       Map<String,Journal.SnapshotState> snapshots,Map<String,SourcePosition> baselines,SourcePosition start){
            SinkAdapter sink=null;FanoutDispatcher dispatcher=null;
            try{
                while(active()){
                    healthy(heartbeat,capture);
                    if (dispatcher != null) {
                        int applied = dispatcher.drain(100);
                        if (applied == 0) Thread.sleep(config.pollIntervalMillis);
                        continue;
                    }
                    Journal.Subscription subscription=null;for(Journal.Subscription sub:journal.subscriptions())if(target.id.equals(sub.id))subscription=sub;
                    if(subscription==null)throw new IllegalStateException("SUBSCRIPTION_NOT_FOUND");
                    if(!"RUNNING".equals(subscription.state)){Thread.sleep(config.pollIntervalMillis);continue;}
                    SubscriberFailure preparation=new SubscriberFailure();preparation.phase=SubscriberFailure.Phase.TARGET_ACTIVATE;
                    try{
                        boolean snapshotDelivered = false;
                        if(sink==null) sink=open(target,generation,journal,lease,subscription.acknowledged,source);
                        if(sink instanceof JdbcSink sql && target.effectiveSyncMode()==PipelineConfig.SyncMode.INCREMENTAL_ONLY
                                && source.hasRelationalSnapshot() && !(source instanceof SlotCaptureSource && schemas.isEmpty()))
                            SnapshotDispatcher.prepareVerifiedBaseline(journal,lease,sql,schemas.values(),snapshots,()->healthy(heartbeat,capture),preparation);
                        else if (sink instanceof MessageSink analytical && analytical.hasAnalyticalBaseline()) {
                            preparation.phase = SubscriberFailure.Phase.TARGET_PREPARE;
                            analytical.prepareAnalyticalBaseline(journal, lease, schemas.values(), snapshots,
                                    () -> healthy(heartbeat, capture), preparation);
                        }
                        else if(start==null) {
                            SnapshotDispatcher.prepare(journal,lease,sink,schemas.values(),snapshots,()->healthy(heartbeat,capture),preparation);
                            snapshotDelivered = schemas.values().stream().anyMatch(sink::includes);
                        }
                        else
                            SnapshotDispatcher.prepareForChanges(lease,sink,schemas.values(),()->healthy(heartbeat,capture),preparation);
                        if(target.effectiveSyncMode()==PipelineConfig.SyncMode.SNAPSHOT_ONLY){
                            try{journal.completeSnapshotDelivery(lease,target.id,snapshots.size());}
                            catch(JdbcJournal.Fenced fenced){throw fenced;}
                            catch(Exception failure){throw new FanoutDispatcher.JournalFailure(Phase.JOURNAL_ACK,failure);}
                            if (snapshotDelivered) System.err.println("TARGET_SNAPSHOT_DELIVERED " + target.id);
                            return;
                        }
                        if (snapshotDelivered) System.err.println("TARGET_SNAPSHOT_DELIVERED " + target.id);
                        if(subscription.errorCode!=null){
                            try{journal.retrying(lease,target.id,null);}catch(Exception storageFailure){throw new SourceFailure(storageFailure);}
                            FailureDiagnostics.targetRetryCleared(target.id);
                        }
                        dispatcher = new FanoutDispatcher(journal, lease, java.util.List.of(sink), schemas, record -> {
                            verifyReference();
                            var normalized = journal.normalize(lease, record, schemas, baselines, source::includes);
                            try {
                                durability.retain(journal, lease);
                            } catch (JdbcJournal.Fenced fenced) {
                                throw fenced;
                            } catch (Exception unavailable) {
                                throw new FanoutDispatcher.JournalFailure(Phase.JOURNAL_STORAGE, unavailable);
                            }
                            return normalized;
                        },start==null?null:position->source.covers(start,position),config.pipelineId);
                    }catch(JdbcJournal.Fenced|SourceFailure|FanoutDispatcher.JournalFailure|InterruptedException global){throw global;}
                    catch(Exception targetFailure){
                        var writer = JdbcTargets.sessionWriter(target.product, target.productId());
                        if(Sql.retryable(targetFailure)||writer!=null&&writer.retryable(targetFailure)){
                            String code=errorCode(targetFailure);
                            if(code.equals("TARGET_PREPARE_ERROR"))code="TARGET_CONNECTION_RETRY";
                            journal.retrying(lease,target.id,code);
                            if(!Objects.equals(subscription.errorCode,code))FailureDiagnostics.targetRetrying(target.id,code,targetFailure);
                            Thread.sleep(config.retryDelayMillis);
                            continue;
                        }
                        String code=errorCode(targetFailure);journal.pauseFailure(lease,target.id,code,preparation);FailureDiagnostics.targetPaused(target.id,code,targetFailure);continue;
                    }
                }
            }catch(Throwable problem){if(active()&&!(problem instanceof InterruptedException))failure.compareAndSet(null,problem);}
            finally{if(sink!=null)try{sink.close();}catch(Exception ignored){/* Source/sink checkpoints resolve any uncertain business commit. */}}
        }
        @Override public void close(){
            // The embedded store can execute file I/O on these threads. Interrupting one can close a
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
        var storage = EmbeddedStorage.installed();
        return storage != null && storage.retryableWrite(failure);
    }

    private static boolean hasCapacityCause(Throwable failure){for(Throwable t=failure;t!=null;t=t.getCause())if(t instanceof JdbcJournal.Capacity)return true;return false;}
    static String sourceErrorCode(Throwable failure, Phase phase, String sourceType) {
        if (phase == Phase.JOURNAL_STORAGE && hasCapacityCause(failure))
            return "JOURNAL_WORKSPACE_REQUIRES_QUOTA_PLAN";
        if ((phase == Phase.JOURNAL_STORAGE || phase == Phase.JOURNAL_ACK) && LocalJournalCheckpointRecovery.missingLob(failure))
            return LocalJournalCheckpointRecovery.DAMAGED;
        String code = sourceErrorCode(failure);
        var source = DatabaseSources.find(sourceType);
        if (source != null) {
            var sql = Sql.sqlCause(failure);
            String diagnostic = source.sourceFailureCode(phase.name(), code, sql == null ? null : sql.getSQLState());
            if (diagnostic != null && diagnostic.matches("[A-Z][A-Z0-9_]{1,120}")) return diagnostic;
        }
        if (phase == Phase.SOURCE_CONNECT) {
            SQLException sql = Sql.sqlCause(failure);
            if (sql != null) {
                String state = sql.getSQLState();
                if (state != null && state.matches("28[A-Z0-9]{3}")) return "SOURCE_AUTHENTICATION_FAILED";
                if (JdbcVendorProfiles.authenticationRejected(sourceType, sql)) return "SOURCE_AUTHENTICATION_FAILED";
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
            if(t instanceof io.github.rivomesh.api.SourceDiagnostic.Evidence evidence){
                String code=evidence.failureCode();
                if(code!=null&&code.matches("[A-Z][A-Z0-9_]{1,120}"))return code;
            }
            if(t.getMessage()!=null&&t.getMessage().matches("[A-Z][A-Z0-9_]{1,120}"))result=t.getMessage();
        }
        return result;
    }
    public static Map<String,Object> check(PipelineConfig config)throws Exception{
        return check(config,false,false);
    }

    public static Map<String,Object> checkInitialized(PipelineConfig config, boolean live)throws Exception{
        return check(config,true,live);
    }

    private static Map<String,Object> check(PipelineConfig config, boolean initialized, boolean live)throws Exception{
        Map<String,Object> result=new LinkedHashMap<>();
        var permissions = new FlowPermissionReview();
        List<TableSchema> tables;
        FidelityPlan verified;
        var externalJournal = "EXTERNAL".equals(config.journal.mode) ? config.journalSettings() : null;
        try(SourceAdapter source=PipelineSources.open(config,"check")){
            if (externalJournal != null && externalJournal.providerProduct != null)
                result.put("journal", JdbcJournal.inspectExternal(externalJournal, source));
            if (config.configuredSourceHistoricalStart()) HistoricalStarts.require(source.type());
            // Use the same identity-bound receipts as capture. Draft checks never open a journal.
            if (initialized && source instanceof SlotCaptureSource slot) {
                try (var journal = new JdbcJournal(config.existingJournalSettings())) {
                    journal.verifyIdentity(config.fingerprint(),config.subscribers());
                    var approved = SourceCaptureRecovery.approvedRecovery(config,journal);
                    if (approved != null) slot.loadApprovedRecovery(journal.captured() == null,approved);
                }
            }
            tables = discoverForReview(source, permissions, false);
            var route = io.github.rivomesh.platform.ReplicationDirectory.validateTask(config, tables, source);
            if (route != null) result.put("captureRouteId",route);
            source.checkReadAccess();
            if (PipelineFileSnapshots.selected(config) || PipelineNativeSnapshots.selected(config))
                PipelineSources.checkSnapshotReads(source, tables);
            if (source instanceof SlotCaptureSource slot) {
                if (initialized) {
                    // Discovery can be slow. Read the durable boundary again just before inspecting slots.
                    try (var journal = new JdbcJournal(config.existingJournalSettings())) {
                        journal.verifyIdentity(config.fingerprint(),config.subscribers());
                        var captured = journal.captured();
                        result.putAll(captured == null ? slot.preflightEvidence() : slot.inspectCheckpoint(captured,live));
                    }
                } else result.putAll(slot.preflightEvidence());
            }
            if (config.configuredHistoricalPreview()) result.putAll(HistoricalStarts.require(source.type())
                    .preview(source, config.configuredSourceHistoricalStart(), tables));
            result.put("sourceTables",tables.size());
            Map<String, List<Map<String, Object>>> analyticalPlans = new java.util.LinkedHashMap<>();
            for (PipelineConfig.Target target : config.targets) {
                var analytical = AnalyticalTargets.find(target.productId());
                if (analytical == null) continue;
                var settings = config.analyticalSettings(target, "connection-check");
                var operations = analytical.provider() instanceof io.github.rivomesh.api.AnalyticalOperations nativeProvider
                        ? nativeProvider : null;
                if (operations != null) operations.validateResolvedRoutes(tables, settings.routing());
                for (TableSchema table : tables) {
                    if (!settings.routing().includes(table)) continue;
                    var plan = operations == null ? analytical.provider().indexPlan(table, settings) : null;
                    var preview = operations == null ? plan == null ? Map.<String,Object>of() : Map.<String,Object>of("plan", plan)
                            : operations.legacyTablePreview(table, settings);
                    if (!preview.isEmpty()) {
                        var item = new LinkedHashMap<String,Object>();
                        item.put("target", target.id);
                        item.put("table", table.qualifiedName());
                        item.putAll(preview);
                        analyticalPlans.computeIfAbsent(analytical.indexPlansKey(), key -> new ArrayList<>()).add(item);
                    }
                }
            }
            result.putAll(analyticalPlans);
            var storagePlans = new LinkedHashMap<String, List<Map<String,Object>>>();
            for (var target : config.targets) {
                var sqlTarget = JdbcVendorProfiles.sqlTarget(target.productId());
                if (sqlTarget == null || sqlTarget.projectionPreviewKey() == null) continue;
                var settings = config.targetSettings(target, null);
                for (var table : tables) if (target.includes(table)) {
                    var columns = sqlTarget.projectionPreview(table, settings.acknowledgeTextConversions);
                    var plan = Map.<String,Object>of("target",target.id,"table",table.qualifiedName(),"columns",columns);
                    storagePlans.computeIfAbsent(sqlTarget.projectionPreviewKey(), key -> new ArrayList<>()).add(plan);
                }
            }
            result.putAll(storagePlans);
            tableRoutes(config,tables,result);
            var projectionReview = ProjectionPreview.inspect(config,tables);
            verified = PipelineFidelity.preview(config,tables,source,projectionReview);
            result.put("projectionPreview",projectionReview);
            addIndexPreview(config,tables,result);
            for (PipelineConfig.Target target : config.targets) {
                var sqlTarget = JdbcVendorProfiles.sqlTarget(target.productId());
                if (sqlTarget == null || !sqlTarget.hasTableValidation()) continue;
                for (TableSchema table : tables) {
                    if (target.includes(table)) JdbcSink.validateNativeTable(sqlTarget,table,target.product,target.uniquePolicy);
                }
            }
            for (PipelineConfig.Target target : config.targets) {
                var pairing = JdbcTargetPairings.find(source.type(), target.productId());
                if (pairing == null) continue;
                for (var table : tables) {
                    if (target.mappings.containsKey(table.database)) pairing.validateProjection(table);
                }
            }
            for (PipelineConfig.Target target : config.targets) {
                if (JdbcSink.requiresOpenedDestinationIdentity(target.productId(), source)) {
                    JdbcSink.checkSeparateSource(config.targetSettings(target, "connection-check"), source);
                } else if (source.requiresSeparateDestination(TaskScopes.target(config, target))) {
                    source.requireSeparateDatabase(PipelineConfig.targetDriver(target), target.url, target.username, target.password);
                }
            }
            TargetPreflightReviews.inspect(config, tables, result);
        }
        List<String> products=new ArrayList<>();
        for(PipelineConfig.Target target:config.targets){
            Object profile;
            try {
                if (target.providedNative()) profile = PipelineNativeSnapshots.checkTarget(target, tables);
                else if (CatalogSnapshots.hasCatalogTargetProfile(target.productId()))
                    profile = CatalogSnapshots.target(target.productId())
                            .checkTarget(NativeSnapshots.login(target.url, target.username, target.password));
                else if (!target.providedAnalytical() && AnalyticalTargets.legacy(target.productId()))
                    profile = AnalyticalTargets.require(target.productId()).probeLabel() + " "
                            + AnalyticalTargets.operations(target.productId()).legacyProbeResult(
                                    config.analyticalSettings(target, "connection-check"));
                else profile = switch(target.product){
                case PROVIDED_FILE -> PipelineFileSnapshots.checkTarget(target, config.destinationTables(tables).apply(target.id));
                case PROVIDED_STATEFUL -> checkStatefulTarget(config, target, tables);
                case PROVIDED_ANALYTICAL -> AnalyticalTargets.require(target.productId()).probeLabel() + " "
                        + AnalyticalTargets.probe(target.productId(), config.analyticalSettings(target, "connection-check"));
                    default -> checkTarget(config, target, tables, permissions,verified);
                };
            } catch (IllegalStateException blocked) {
                var endpoint = JdbcEndpointProfiles.find(target.productId());
                String writeBlock = endpoint == null ? null : endpoint.unqualifiedWriteCode();
                if (writeBlock == null || !writeBlock.equals(blocked.getMessage())) throw blocked;
                profile = blocked.getMessage();
            }
            products.add(target.id+": "+profile);
        }
        result.put("targets",products);
        if (externalJournal != null && externalJournal.providerProduct == null)
            result.put("journal", JdbcJournal.inspectExternal(externalJournal));
        if (permissions.present()) result.put("permissionReview", permissions.view());
        return result;
    }

    public static Map<String,Object> previewProjection(PipelineConfig config)throws Exception{
        return previewProjection(config,FidelityPlan.Origin.EDIT);
    }

    public static Map<String,Object> previewProjection(PipelineConfig config,boolean checkDraft)throws Exception{
        return previewProjection(config, checkDraft ? FidelityPlan.Origin.CREATE : FidelityPlan.Origin.EDIT);
    }

    public static Map<String,Object> previewProjection(PipelineConfig config,FidelityPlan.Origin origin)throws Exception{
        boolean checkDraft = origin.draft();
        String failureScope="SOURCE_RESOURCE";
        try(SourceAdapter source=PipelineSources.open(config,"check")){
            if (checkDraft && source instanceof SlotCaptureSource slot) slot.checkDraftPosition();
            var permissions = new FlowPermissionReview();
            List<TableSchema> tables = discoverForReview(source, permissions, true);
            if (checkDraft && source.draftReadAccess() == SourceAdapter.DraftReadAccess.VERIFY_BEFORE_PROJECTION)
                source.checkReadAccess();
            failureScope="MAPPING";
            var projection = ProjectionPreview.inspect(config,tables,origin.draft() || config.fidelityPlan != null);
            tableRoutes(config, tables, config.datasetRouting == null ? null : projection);
            var verified = PipelineFidelity.preview(config,tables,source,projection,TargetPreflightReviews.inspectors(config),origin);
            if(checkDraft)previewDraftChecks(config,source,tables,permissions,projection,verified);
            if (permissions.present()) projection.put("permissionReview", permissions.view());
            TargetPreflightReviews.inspect(config, tables, projection);
            return projection;
        } catch (Exception failure) {
            if (!checkDraft || failure instanceof InterruptedException) throw failure;
            var checks=new ArrayList<DraftCheck>();
            String object = failure instanceof SourceDiagnostic.Evidence evidence ? evidence.sourceObject() : null;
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

    private static boolean draftPermissionTarget(TargetProduct product) {
        return product.catalogWriter() || product.requiresEndpointProfile();
    }

    private static void previewDraftChecks(PipelineConfig config,SourceAdapter source,List<TableSchema> tables,
                                           FlowPermissionReview permissions,Map<String,Object> projection,FidelityPlan verified)throws InterruptedException{
        var checks=new ArrayList<DraftCheck>();
        boolean providedMessage = MessageSourceTasks.usesProviderSettings(config.source, config.effectiveSourceType());
        String type = providedMessage ? config.effectiveSourceType() : source.type();
        if (providedMessage || BrokerMessageBindings.source(type) || MessageConnectorV1.source(type) != null) {
            try {
                if(providedMessage || BrokerMessageBindings.verifyDraftResource(type) || MessageConnectorV1.source(type) != null)
                    source.validateFailover(null,List.of());
                checks.add(new DraftCheck(type,"SOURCE_RESOURCE","OBSERVED","WIZARD_RESOURCE_OBSERVED",null,null));
            }catch(InterruptedException interrupted){
                throw interrupted;
            }catch(Exception failure){
                checks.add(new DraftCheck(type,"SOURCE_RESOURCE","BLOCKED",sourceErrorCode(failure),null,null));
            }
        }else if (source.draftReadAccess() == SourceAdapter.DraftReadAccess.CHECK_RESOURCE) {
            try {
                source.checkReadAccess();
                checks.add(new DraftCheck(type,"SOURCE_RESOURCE","OBSERVED","WIZARD_RESOURCE_OBSERVED",null,null));
            } catch (InterruptedException interrupted) {
                throw interrupted;
            } catch (Exception failure) {
                checks.add(new DraftCheck(type,"SOURCE_RESOURCE","BLOCKED",sourceErrorCode(failure),null,null));
            }
        }else if (PipelineFileSnapshots.selected(config) || PipelineNativeSnapshots.selected(config)) {
            try {
                PipelineSources.checkSnapshotReads(source, tables);
                checks.add(new DraftCheck(type,"SOURCE_RESOURCE","OBSERVED","WIZARD_RESOURCE_OBSERVED",null,null));
            } catch (InterruptedException interrupted) {
                throw interrupted;
            } catch (Exception failure) {
                checks.add(new DraftCheck(type,"SOURCE_RESOURCE","BLOCKED",sourceErrorCode(failure),null,null));
            }
        }else if (source.draftReadAccess() == SourceAdapter.DraftReadAccess.VERIFY_BEFORE_PROJECTION) {
            checks.add(new DraftCheck(type,"SOURCE_RESOURCE","OBSERVED","WIZARD_RESOURCE_OBSERVED",null,null));
        }else checks.add(permissionDraftCheck(type,"SOURCE_PRIVILEGES",permissions.draftSummary(null)));
        for(PipelineConfig.Target target:config.targets){
            String scope=draftTargetScope(target);
            boolean analytical = target.providedAnalytical();
            if (analytical || CatalogSnapshots.hasCatalogTargetProfile(target.productId())
                    || StatefulTargets.supports(target.productId()) || target.providedNative() || target.providedFile()) {
                try {
                    if (analytical) AnalyticalTargets.probe(target.productId(), config.analyticalSettings(target, "connection-check"));
                    else if (StatefulTargets.supports(target.productId())) checkStatefulTarget(config, target, tables);
                    else if (target.providedNative()) PipelineNativeSnapshots.checkTarget(target, tables);
                    else if (target.providedFile()) PipelineFileSnapshots.checkTarget(target, config.destinationTables(tables).apply(target.id));
                    else CatalogSnapshots.target(target.productId())
                        .checkTarget(NativeSnapshots.login(target.url, target.username, target.password));
                    checks.add(new DraftCheck(target.id,scope,"OBSERVED","WIZARD_CHECK_OBSERVED",null,null));
                } catch (InterruptedException interrupted) {
                    throw interrupted;
                } catch (Exception failure) {
                    checks.add(new DraftCheck(target.id,scope,"BLOCKED",sourceErrorCode(failure),null,null));
                }
                continue;
            }
            var nativeWriter = JdbcVendorProfiles.sqlTarget(target.productId());
            if(!target.product.messaging()&&!target.reuseBusinessStructure()&&!draftPermissionTarget(target.product)
                    && (nativeWriter == null || nativeWriter.writePermissions() == null)
                    && JdbcTargets.find(target.productId()) == null
                    && JdbcVendorProfiles.pgTarget(target.productId()) == null){
                checks.add(new DraftCheck(target.id,scope,"UNCONFIRMED","WIZARD_TARGET_CHECK_UNAVAILABLE",null,null));
                continue;
            }
            try {
                if (JdbcSink.requiresOpenedDestinationIdentity(target.productId(), source))
                    JdbcSink.checkSeparateSource(config.targetSettings(target, "connection-check"), source);
                checkTarget(config,target,tables,permissions,verified);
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
        return source.discoverForPermissionReview(permissions == null ? null : permissions::productReview, projectionOnly);
    }

    /** The same resolver checks discovery before delivery and supplies the operator's preview. */
    private static void tableRoutes(PipelineConfig config,Collection<TableSchema> tables,Map<String,Object> preview){
        if (config.datasetRouting != null) {
            var projection = config.datasetRouting.compile(config, tables);
            if (preview != null) preview.put("datasetRouting", Map.of("reference", projection.reference(),
                    "bindings", config.datasetRouting.bindings(), "sources", config.datasetRouting.dataset().inputs(),
                    "sample", projection.preview()));
            return;
        }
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

    private static Object checkSessionTarget(PipelineConfig config, PipelineConfig.Target target, Connection connection,
                                             io.github.rivomesh.api.JdbcSessionWriter writer) throws Exception {
        var profile = writer.openWriter(connection);
        writer.verifySourcePair(connection, config.effectiveSourceType());
        if (target.effectiveSyncMode() == PipelineConfig.SyncMode.INCREMENTAL_ONLY)
            writer.requireExistingBaseline(connection);
        return profile;
    }

    private static Object checkTarget(PipelineConfig config, PipelineConfig.Target target, List<TableSchema> inputs,
                                      FlowPermissionReview permissions,FidelityPlan verified) throws Exception {
        if(target.product.messaging()){
            if (MessagePublishers.usesNativeRelay(config, target)) MessagePublishers.probeRelay(config, target);
            else MessagePublishers.check(target);
            return target.productId();
        }
        var tables = config.destinationTables(inputs).apply(target.id);
        try(Connection c=JdbcConnections.open(PipelineConfig.targetDriver(target),target.url,target.username,target.password)){
            if (target.tableRoutes.stream().anyMatch(TableRouting.Rule::sharded))
                JdbcTargets.requireMaintenance(target.productId()).hashPartitions().requireVersion(c);
            var vendor = JdbcVendorProfiles.find(target.productId());
            var pairing = JdbcTargetPairings.find(config.effectiveSourceType(), target.productId());
            var writer = JdbcTargets.sessionWriter(target.product, target.productId());
            var legacy = JdbcTargets.legacyWriter(target.product);
            var endpoint = JdbcEndpointProfiles.target(target.product, target.productId());
            Object connectionProfile;
            if (endpoint != null) {
                connectionProfile = endpoint.inspect(c, Purpose.CATALOG);
                if (endpoint.checksTargetPairing() && pairing != null) pairing.checkConnection(c);
            } else {
                connectionProfile = writer != null ? checkSessionTarget(config, target, c, writer)
                    : vendor != null ? vendor.checkWriter(c, target.metadataSchema) : target.product.mppCatalog()
                    ? AnalyticalJdbcProfile.requireWritableCoordinator(c, target.productId())
                    : legacy != null && legacy.qualifiesWithSessionInspection(target.productId())
                    ? legacy.observeWritableEndpoint(c, target.productId())
                    : target.product.probesLegacyPairing() && pairing != null ? pairing.checkConnection(c)
                    : switch(target.product){
                case PROVIDED_JDBC -> target.providedJdbc()
                        ? target.productId() + " " + target.jdbcPolicy().entry().provider().inspect(c).version()
                        : c.getMetaData().getDatabaseProductName();
                default -> c.getMetaData().getDatabaseProductName();
                };
            }
            var sqlTarget = vendor == null ? null : vendor.sqlTarget();
            if (sqlTarget != null && sqlTarget.requiresPrecreatedNamespaces()) {
                sqlTarget.schemaExists(c,target.metadataSchema);
                for (String schema : target.mappings.values()) sqlTarget.schemaExists(c,schema);
            }
            if(sqlTarget!=null&&target.effectiveSyncMode()==PipelineConfig.SyncMode.INCREMENTAL_ONLY)
                sqlTarget.requireBaselineEngine(c);
            if(target.effectiveSyncMode()==PipelineConfig.SyncMode.INCREMENTAL_ONLY&&target.product.requiresLegacyIncrementalReceipt())
                JdbcSink.requireLegacyBaseline(c,target.productId());
            JdbcSink.checkReceiptLayout(c,config.targetSettings(target,null));
            if (target.reuseBusinessStructure()) {
                var settings = config.targetSettings(target,"structure-check",verified!=null);
                if (verified!=null && settings.nativePlan!=null) settings.verifiedOutput=verified.output(target.id);
                JdbcSink.checkExistingBusinessStructure(c,settings,tables);
            }
            var review = JdbcTargets.permissionReview(target.productId());
            if (review != null) {
                var routing = target.routing();
                Iterable<io.github.rivomesh.api.JdbcPermissionReview.Relation> relations = () -> tables.stream()
                        .map(routing::resolve).filter(Objects::nonNull)
                        .map(table -> new io.github.rivomesh.api.JdbcPermissionReview.Relation(table.namespace(), table.table()))
                        .iterator();
                review.inspect(c, new io.github.rivomesh.api.JdbcPermissionReview.Destination(target.id,
                        target.metadataSchema, TargetOwnership.CURRENT_TABLE, relations), permissions.productReview());
            }
            var writes = writer != null ? writer.writePermissions() : sqlTarget == null ? null : sqlTarget.writePermissions();
            if (writes == null) writes = JdbcTargets.writePermissions(target.productId());
            if (writes == null && vendor != null && vendor.pgTarget() != null) {
                var profile = vendor.pgTarget();
                writes = new PgColumnWritePermissions(profile.permissionRelation(), profile.permissionRefusal(),
                        ignored -> true, false);
            }
            if (writes != null) {
                var routing = target.routing();
                var relations = new ArrayList<io.github.rivomesh.api.JdbcWritePermissions.Relation>();
                for (var table : tables) {
                    var destination = routing.resolve(table);
                    if (destination == null) continue;
                    relations.add(new io.github.rivomesh.api.JdbcWritePermissions.Relation(destination.namespace(), destination.table(),
                            table.columns.stream().map(column -> column.name).toList(), table.keyless()));
                }
                writes.inspect(c, new io.github.rivomesh.api.JdbcWritePermissions.Destination(target.id,
                        target.metadataSchema, io.github.rivomesh.api.TaskScope.Mode.valueOf(target.effectiveSyncMode().name()),
                        relations, routing.namespaces()), permissions.productReview());
            }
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
            if(target.reuseBusinessStructure()||target.product.nativeCompatibilityCatalog()||!target.product.jdbcSink())continue;
            TableRouting routing=target.routing();
            for(TableSchema table:tables) {
                if(!routing.includes(table))continue;
                boolean strict = config.fidelityPlan != null && target.typeProfile(config.effectiveSourceType(),true) != null;
                for(IndexPolicy.Decision decision:IndexPolicy.plan(table,target.product,
                        strict ? JdbcSink.UniquePolicy.PRESERVE : target.uniquePolicy,strict)) {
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
