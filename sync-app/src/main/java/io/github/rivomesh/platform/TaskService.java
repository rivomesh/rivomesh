package io.github.rivomesh.platform;

import io.github.rivomesh.cdc.JdbcMysqlSchemaMigration;
import io.github.rivomesh.cdc.JdbcOracleColumnMigration;
import io.github.rivomesh.cdc.PostgresTruncateRecovery;
import io.github.rivomesh.*;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.KafkaNoticePlanning;
import io.github.rivomesh.cdc.KafkaPhysicalReceipt;
import io.github.rivomesh.cdc.KafkaNoticeWriterReview;
import io.github.rivomesh.cdc.KafkaRecoveryReview;
import io.github.rivomesh.cdc.TargetProduct;
import io.github.rivomesh.validation.ValidationArchive;
import io.github.rivomesh.validation.ValidationRetention;
import java.io.*;
import java.nio.channels.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.sql.SQLException;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

/** Durable operator intent, bounded asynchronous controls, and an isolated JVM for each configuration. */
public final class TaskService implements AutoCloseable {
    public static final class Conflict extends IllegalStateException { public Conflict(String code) { super(code); } }
    public static final class Operation {
        public String id, action, subscriptionId, status="PENDING", code, createdAt=Instant.now().toString(), finishedAt;
        public long errorCount=-1;
        public String actorId,actorRole;
        public Map<String,Object> result=new LinkedHashMap<>();
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public KafkaRecoveryReview.Observation kafkaReview;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public ValidationRequest validation;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public RepairRequest repair;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public CommitRequest commit;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public SkipRequest skip;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public GapVerificationRequest gap;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public CompensationRequest compensation;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public CorrectionRequest correction;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String gapPlanId;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String skipPlanId;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String failureEvidenceId;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String failureActorRevision;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String captureBoundaryHash;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String mysqlDdlPlanHash,postgresTruncatePlanHash,oracleColumnPlanHash;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public CaptureExclusionRequest captureExclusion;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public ValidationRetention.Request validationRetention;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public ValidationArchive.Request validationArchive;
        public boolean cancelRequested;
    }
    public static final class Control {
        public String revision=UUID.randomUUID().toString(), desired="STOPPED", fingerprint;
        public String createdBy,createdRole,createdAt;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String archivedAt, archivedBy;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String deletedAt;
        public String configurationVersion,configurationHash,configurationFile;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public ManagedRecipientImport.Receipt recipientImport;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String recipientStart;
        public List<Operation> operations=new ArrayList<>();
    }
    public static final class Receipt {
        public String taskId, signature, actorId,actorRole;
        public Receipt() {}
        Receipt(String taskId,String signature) { this.taskId=taskId; this.signature=signature; }
    }
    public static final class Registry {
        public int version=1;
        public String auditIdentity;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String sharedAccessIdentity,sharedClusterId;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String globalTaskIdentity,globalNodeId,ownerDirectoryIdentity;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public AccountDirectory.State accounts;
        public Map<String,Control> tasks=new LinkedHashMap<>();
        public Map<String,Receipt> requests=new LinkedHashMap<>();
        public List<AuditStore.Event> auditOutbox=new ArrayList<>();
    }
    private static final class Entry {
        final Path path,configurationFile; final TaskDefinition config;
        volatile boolean projectionPending; final AtomicBoolean busy=new AtomicBoolean();
        volatile TaskWorker worker;
        volatile TaskWorker.Diagnostic workerDiagnostic;
        volatile Map<String,Object> database=Collections.emptyMap();
        volatile String observedAt, problem, workerState="STOPPED";
        volatile boolean statusAvailable;
        volatile int exits; volatile long retryAt;
        long recoveryReceiptRetryAt;
        boolean permit;
        boolean ratisHandoff;
        Entry(Path path,Path configurationFile,TaskDefinition config) { this.path=path;this.configurationFile=configurationFile; this.config=config; }
    }
    private final PlatformConfig config;
    private final TaskBackend backend;
    private final ConfigurationVersions versions;
    private AuditStore audit;
    private SharedAccessStore sharedAccess;
    private volatile RatisManagedAccess ratisAccess;
    private boolean ratisAccessPinned;
    private String auditProblem;
    private final ConfigurationDocuments documents;
    private final WorkerDiagnostics.ReadBudget diagnosticReads=new WorkerDiagnostics.ReadBudget();
    private final TaskWorker.Factory workers;
    private final Map<String,Entry> entries=new LinkedHashMap<>();
    private final Map<String,Thread> operationThreads=new ConcurrentHashMap<>();
    private final Map<String,AtomicBoolean> recoveryCancellations=new HashMap<>();
    private final Set<String> ownerRequests=new HashSet<>();
    private final Set<String> ownerStartBlocks=new HashSet<>(),retiredOwners=new HashSet<>();
    private volatile OwnerWorkerLease ownerWorkerLease;
    @FunctionalInterface interface RatisTaskAdmission {
        void require(TaskDefinition task, ControlStore.Lease lease);
    }
    private volatile RatisTaskAdmission ratisTaskAdmission;
    private java.util.function.Predicate<String> ratisWorkerStartAllowed;
    @FunctionalInterface interface KafkaGrantIssuer {KafkaPhysicalReceipt.Grant issue(String task,String projection)throws Exception;}
    private volatile KafkaGrantIssuer kafkaGrantIssuer;
    private final List<Map<String,String>> invalid=new ArrayList<>();
    private final Path statePath, logDirectory, workerDirectory;
    private final FileChannel lockChannel;
    private final FileLock lock;
    private final ScheduledExecutorService scheduler;
    private final ExecutorService controls;
    private final ExecutorService validations;
    private final Semaphore slots;
    private volatile boolean closed;
    private boolean schedulingStarted;
    private Registry registry;
    private final AccountDirectory.State configuredAccounts;

    public TaskService(PlatformConfig c) throws Exception {
        this(c,new TaskBackend.Database(),TaskWorker.Jvm.factory(c));
    }
    public TaskService(PlatformConfig c,TaskBackend backend,TaskWorker.Factory workers) throws Exception {
        this(c,backend,workers,true);
    }
    private TaskService(PlatformConfig c,TaskBackend backend,TaskWorker.Factory workers,boolean online) throws Exception {
        c.validate();configuredAccounts=AccountDirectory.configured(c); this.config=c; this.backend=backend; this.workers=workers;slots=new Semaphore(c.maxRunningTasks);
        if (c.cluster != null && c.cluster.ratis != null && c.cluster.ratis.commandKey != null) {
            var referenceCipher = new ControlCipher(c.cluster.ratis.commandKey, c.cluster.id, "ratis-task-configuration");
            var referenceKey = Base64.getUrlDecoder().decode(referenceCipher.signature(c.cluster.nodeId));
            documents = new ConfigurationDocuments(referenceKey);
            Arrays.fill(referenceKey, (byte) 0);
        } else {
            documents = new ConfigurationDocuments();
        }

        Path data=Paths.get(c.dataDirectory).toAbsolutePath().normalize();
        PrivateFiles.directory(data); PrivateFiles.directory(Paths.get(c.tasksDirectory));
        logDirectory=data.resolve("logs"); PrivateFiles.directory(logDirectory);
        workerDirectory=data.resolve("worker-configs");PrivateFiles.directory(workerDirectory);
        statePath=data.resolve("controller.json");
        versions=new ConfigurationVersions(data);
        lockChannel=FileChannel.open(data.resolve("controller.lock"),StandardOpenOption.CREATE,StandardOpenOption.WRITE);
        FileLock acquired;
        try { acquired=lockChannel.tryLock(); }
        catch (OverlappingFileLockException e) { lockChannel.close(); throw new Conflict("CONTROLLER_ALREADY_RUNNING"); }
        if (acquired==null) { lockChannel.close(); throw new Conflict("CONTROLLER_ALREADY_RUNNING"); }
        lock=acquired;
        try {
            if ((c.cluster == null || c.cluster.ratis == null)
                    && Files.exists(data.resolve("ratis-control/identity"), LinkOption.NOFOLLOW_LINKS)) {
                throw new IOException("RATIS_CONTROL_REQUIRED");
            }
            Path accessMarker = data.resolve("ratis-managed-access");
            if (Files.isSymbolicLink(accessMarker)) throw new IOException("RATIS_ACCESS_MARKER_INVALID");
            if (Files.exists(accessMarker)) {
                if (!c.ratisManagedAccess() || !c.cluster.id.equals(new String(PrivateFiles.read(accessMarker, 256), StandardCharsets.UTF_8))) {
                    throw new IOException("RATIS_MANAGED_ACCESS_REQUIRED");
                }
                ratisAccessPinned = true;
            }
            audit=new AuditStore(data,c.auditMaxEvents);
            if (Files.isSymbolicLink(statePath)) throw new IOException("SYMLINK_STATE");
            registry=Files.exists(statePath)?Model.JSON.readValue(Files.readAllBytes(statePath),Registry.class):new Registry();
            if ((registry.version!=1&&registry.version!=2&&registry.version!=3&&registry.version!=4) || registry.tasks==null || registry.requests==null || registry.auditOutbox==null) throw new IOException("CONTROL_STATE_INVALID");
            if(c.cluster!=null&&!c.cluster.executes()){
                boolean files;try(Stream<Path> paths=Files.list(Paths.get(c.tasksDirectory))){files=paths.anyMatch(p->p.getFileName().toString().matches(".*\\.ya?ml"));}
                if(!registry.tasks.isEmpty()||files)throw new Conflict("CONTROLLER_EXECUTION_DIRECTORY_NOT_EMPTY");
            }
            if(c.cluster!=null&&c.cluster.sharedTasks&&registry.version<4){
                boolean files;try(Stream<Path> paths=Files.list(Paths.get(c.tasksDirectory))){files=paths.anyMatch(p->p.getFileName().toString().matches(".*\\.ya?ml"));}
                if(!registry.tasks.isEmpty()||files)throw new Conflict("GLOBAL_TASK_IMPORT_REQUIRED");
            }
            if(registry.auditIdentity!=null&&!registry.auditIdentity.equals(audit.identity()))throw new IOException("AUDIT_STORE_IDENTITY_CHANGED");
            registry.auditIdentity=audit.identity();
            if(registry.version==2&&registry.accounts==null||registry.version==1&&registry.accounts!=null)throw new IOException("ACCOUNT_STATE_INVALID");
            if(registry.version>=3&&(registry.sharedAccessIdentity==null||!registry.sharedAccessIdentity.matches("[a-f0-9-]{36}")||registry.sharedClusterId==null||c.cluster==null||!c.cluster.sharedAccess||!registry.sharedClusterId.equals(c.cluster.id)))throw new IOException("SHARED_ACCESS_REQUIRED");
            if(registry.version<3&&(registry.sharedAccessIdentity!=null||registry.sharedClusterId!=null))throw new IOException("CONTROL_STATE_INVALID");
            if(registry.version==4&&(c.cluster==null||!c.cluster.sharedTasks||!Objects.equals(c.cluster.nodeId,registry.globalNodeId)||!uuid(registry.globalTaskIdentity)||!uuid(registry.ownerDirectoryIdentity)))throw new IOException("GLOBAL_TASK_AUTHORITY_REQUIRED");
            if(registry.version!=4&&(registry.globalTaskIdentity!=null||registry.globalNodeId!=null||registry.ownerDirectoryIdentity!=null))throw new IOException("CONTROL_STATE_INVALID");
            if(registry.accounts==null&&((Number)audit.accessAnchor().get("version")).longValue()>0)throw new IOException("ACCOUNT_STATE_REQUIRED");
            if (c.ratisManagedAccess() && registry.accounts != null) throw new Conflict("RATIS_ACCESS_MIGRATION_REQUIRED");
            if(registry.accounts!=null)AccountDirectory.validate(registry.accounts);
            else if(!c.ratisManagedAccess()&&c.accessMode==PlatformConfig.AccessMode.MANAGED&&(c.cluster==null||!c.cluster.sharedAccess)){
                if(((Number)audit.accessAnchor().get("version")).longValue()>0)throw new IOException("ACCOUNT_STATE_REQUIRED");
                AccountDirectory.State initial=Model.JSON.readValue(Model.JSON.writeValueAsBytes(configuredAccounts),AccountDirectory.State.class);initial.managed=true;initial.identity=UUID.randomUUID().toString();initial.revision=UUID.randomUUID().toString();initial.version=1;AccountDirectory.validate(initial);registry.version=2;registry.accounts=initial;registry.auditOutbox.add(AccountDirectory.event(initial,"ACTIVATE",null,null));
            }

            Set<Path> managed=new HashSet<>();
            for(Map.Entry<String,Control> registered:registry.tasks.entrySet())if(registered.getValue().configurationVersion!=null){Control state=registered.getValue();Path file=configurationFile(state.configurationFile);if(!managed.add(file))throw new IOException("CONTROL_STATE_INVALID");loadManaged(registered.getKey(),state,file);}
            try (Stream<Path> paths=Files.list(Paths.get(c.tasksDirectory))) {
                paths.filter(p -> !managed.contains(p.toAbsolutePath().normalize())&&p.getFileName().toString().matches(".*\\.ya?ml")).sorted().forEach(p -> load(p));
            }
            if(registry.version>=3){verifyAccessAnchor();bindSharedAccess();}
            persist(registry);
            flushAudit();verifyAccessAnchor();
            if(c.cluster!=null&&c.cluster.sharedAccess&&sharedAccess==null)bindSharedAccess();
            AuditStore.Event started=new AuditStore.Event();started.kind="AGENT".equals(nodeRole())?"AGENT_STARTED":"CONTROLLER_STARTED";started.status="READY";appendAudit(started);
        } catch (Exception e) { if(audit!=null)try{audit.close();}catch(IOException ignored){}lock.release(); lockChannel.close(); throw e; }
        controls=Executors.newFixedThreadPool(c.controlThreads,daemon("rivomesh-control"));
        validations=new ThreadPoolExecutor(1,1,0,TimeUnit.MILLISECONDS,new ArrayBlockingQueue<>(c.maxTasks),daemon("rivomesh-validation"),new ThreadPoolExecutor.AbortPolicy());
        scheduler=Executors.newSingleThreadScheduledExecutor(daemon("rivomesh-scheduler"));
        if(online&&(c.cluster==null||!c.cluster.sharedTasks&&c.cluster.ratis==null))beginOwnerScheduling();
    }
    static TaskService deferredOwner(PlatformConfig config,TaskBackend backend,TaskWorker.Factory workers)throws Exception{
        if(config.cluster==null||!config.cluster.sharedAccess)throw new IllegalArgumentException("OWNER_SHARED_STORE_REQUIRED");return new TaskService(config,backend,workers,false);
    }
    synchronized void beginOwnerScheduling() {
        ensureOpen();
        if (config.cluster != null && !config.cluster.executes()) throw new Conflict("OWNER_ROLE_REQUIRED");
        if (config.cluster != null && config.cluster.ratis != null && ratisTaskAdmission == null) {
            throw new Conflict("OWNER_WORKER_LEASE_REQUIRED");
        }
        if (!schedulingStarted) {
            scheduler.scheduleWithFixedDelay(this::schedule, 0, config.pollMillis, TimeUnit.MILLISECONDS);
            schedulingStarted = true;
        }
    }
    void bindOwnerWorkerLease(OwnerWorkerLease lease){ownerWorkerLease=Objects.requireNonNull(lease);}
    void bindRatisWorkerLease(OwnerWorkerLease lease, RatisTaskAdmission admission,
                              java.util.function.Predicate<String> startAllowed) {
        bindOwnerWorkerLease(lease);
        ratisWorkerStartAllowed = Objects.requireNonNull(startAllowed);
        ratisTaskAdmission = Objects.requireNonNull(admission);
    }

    private boolean confirmRatisTask(Entry entry) {
        RatisTaskAdmission admission = ratisTaskAdmission;
        if (admission == null) return true;
        var lease = ownerWorkerLease.launchGeneration();
        if (lease != null) {
            try {
                admission.require(entry.config, lease);
                if (ownerWorkerLease.permitsStart(lease)) return true;
            } catch (ControlStore.Fenced | ControlStore.Expired | ControlStore.Unavailable unavailable) {
                // Keep unstarted work pending until the node can confirm a new admission.
            }
        }
        entry.problem = "CONTROL_STORE_UNAVAILABLE";
        return false;
    }

    void bindKafkaGrantIssuer(KafkaGrantIssuer issuer){kafkaGrantIssuer=Objects.requireNonNull(issuer);}

    record KafkaGrantInput(String version, PipelineConfig pipeline) {}
    record KafkaHistoryInitial(String version, String requestId, Map<String, KafkaHistoryEnrollments.FixedRoute> routes) {}

    synchronized KafkaGrantInput kafkaGrantInput(String task, String projection) {
        var entry = require(task);
        var current = registry.tasks.get(task);
        if (current.configurationVersion == null) {
            throw new Conflict("KAFKA_PHYSICAL_CONFIGURATION_NOT_ACTIVE");
        }
        if (!entry.config.workerYaml.equals(projection)) {
            throw new Conflict("KAFKA_PHYSICAL_WORKER_PROJECTION_CHANGED");
        }
        return new KafkaGrantInput(current.configurationVersion, entry.config.pipeline);
    }

    synchronized KafkaHistoryInitial kafkaHistoryInitial(String task) throws Exception {
        var current = registry.tasks.get(task);
        String version = current.configurationVersion, hash = current.configurationHash;
        var activeRoutes = KafkaHistoryEnrollments.fixedRoutes(require(task).config.workerYaml);
        Set<String> seen = new HashSet<>();
        while (version != null && seen.add(version)) {
            var stored = versions.read(task, version, hash);
            if (!KafkaHistoryEnrollments.requested(stored.yaml)
                    || !activeRoutes.equals(KafkaHistoryEnrollments.fixedRoutes(stored.yaml))) {
                throw new Conflict("KAFKA_HISTORY_ORIGIN_AUTHORITY_CHANGED");
            }
            var metadata = stored.version;
            if (metadata.parent == null && "CREATE".equals(metadata.action) && metadata.requestId != null) {
                return new KafkaHistoryInitial(metadata.id, metadata.requestId, activeRoutes);
            }
            version = metadata.parent;
            hash = metadata.parentHash;
        }
        throw new Conflict("KAFKA_HISTORY_ORIGIN_CREATE_REQUIRED");
    }

    private KafkaPhysicalReceipt.Grant kafkaGrant(Entry entry)throws Exception{
        KafkaGrantIssuer issuer=kafkaGrantIssuer;
        PipelineConfig pipeline=entry.config.pipeline;
        boolean enrolled=pipeline!=null&&pipeline.kafkaHistoryFromFirstSend;
        if(issuer==null&&enrolled)throw new Conflict("KAFKA_HISTORY_ORIGIN_MANAGED_GRANT_REQUIRED");
        KafkaPhysicalReceipt.Grant grant=issuer!=null&&pipeline!=null
                &&pipeline.targets.stream().anyMatch(target->target.product==TargetProduct.KAFKA)
                ?issuer.issue(entry.config.jobId,entry.config.workerYaml):null;
        if(enrolled)entry.config.holdExistingLocalJournal();
        return grant;
    }

    private OwnerWorkerLease managedWorkerLease(Entry entry){
        if (config.cluster != null && config.cluster.ratis != null) return ownerWorkerLease;
        PipelineConfig pipeline=entry.config.pipeline;
        return pipeline!=null&&(pipeline.journal.managedWriter||pipeline.kafkaHistoryFromFirstSend)?ownerWorkerLease:null;
    }
    synchronized void holdOwnerStart(String task,boolean hold){if(hold)ownerStartBlocks.add(task);else ownerStartBlocks.remove(task);}
    synchronized ManagedRecipientImport.Receipt installStoppedRecipient(ManagedRecipientImport.Grant grant,
            ManagedRecipientImport.FrozenConfig frozen)throws Exception{
        ensureOpen();
        ManagedRecipientImport.Receipt receipt=ManagedRecipientImport.validate(grant,frozen);
        HandoffPreparations.Plan plan=grant.committed();HandoffPreparations.WriterCommit commit=plan.writerCommit();
        HandoffPreparations.Binding destination=plan.evidence().candidate();
        if(config.cluster==null||!config.cluster.sharedTasks||!config.cluster.executes()
                ||!destination.node().equals(config.cluster.nodeId)||!grant.authority().equals(registry.globalTaskIdentity)
                ||!destination.directory().equals(registry.ownerDirectoryIdentity))throw new ControlStore.Fenced();
        String id=plan.task();
        TaskDefinition parsed=parseTask(frozen.successorYaml());
        if(!id.equals(parsed.jobId))throw new Conflict("HANDOFF_RECIPIENT_FROZEN_CONFIG_CHANGED");
        Control existing=registry.tasks.get(id);
        if(existing!=null){
            Entry entry=require(id);
            if(!receipt.equals(existing.recipientImport)||!"STOPPED".equals(existing.desired)||entry.worker!=null&&entry.worker.alive()
                    ||!commit.revision().equals(existing.revision)||!commit.configuration().equals(existing.configurationVersion)
                    ||!parsed.fingerprint().equals(existing.fingerprint)||!existing.operations.isEmpty()
                    ||!frozen.successorYaml().equals(versions.read(id,existing.configurationVersion,existing.configurationHash).yaml))
                throw new Conflict("HANDOFF_RECIPIENT_LOCAL_CONFIGURATION_CHANGED");
            return projectStoppedRecipient(entry,receipt);
        }
        validateTask(parsed,null);
        Path path=configurationFile(id+".yml");
        if(Files.exists(path,LinkOption.NOFOLLOW_LINKS))throw new Conflict("CONFIG_FILE_EXISTS");
        ConfigurationVersions.Stored stored=versions.importHandoff(id,commit.configuration(),frozen.successorYaml(),plan.id(),plan.closedAt());
        Control admitted=new Control();admitted.revision=commit.revision();admitted.fingerprint=parsed.fingerprint();
        admitted.configurationVersion=stored.version.id;admitted.configurationHash=stored.hash;admitted.configurationFile=path.getFileName().toString();
        admitted.recipientImport=receipt;
        Registry next=copy();next.tasks.put(id,admitted);
        AuditStore.Event event=new AuditStore.Event();event.kind="HANDOFF_RECIPIENT_CONFIG_IMPORTED";event.taskId=id;
        event.actorId=commit.actor();event.actorRole="ADMIN";event.subjectId=commit.configuration();
        event.clientRequestHash=AuditStore.hash(plan.id());event.operationHash=receipt.configurationSha256();event.status="STOPPED";
        next.auditOutbox.add(event);
        persist(next);
        Entry entry=new Entry(stored.document,path,parsed);entries.put(id,entry);
        return projectStoppedRecipient(entry,receipt);
    }
    HandoffEvidenceAdoption.Receipt installAdoptedHandoffEvidence(ManagedRecipientImport.Grant grant)throws Exception{
        ControlCipher guard;
        synchronized(this){
            requireEvidenceRecipient(grant);
            guard=new ControlCipher(config.cluster.taskKey,config.cluster.id,registry.globalTaskIdentity);
        }
        HandoffEvidenceAdoption.Receipt result=HandoffEvidenceAdoption.install(statePath.getParent(),grant.committed(),guard);
        synchronized(this){requireEvidenceRecipient(grant);}
        return result;
    }
    synchronized io.github.rivomesh.PipelineConfig parkedFenceConfig(ManagedRecipientImport.Grant grant)throws Exception{
        requireEvidenceRecipient(grant);
        var configured=require(grant.committed().task()).config.pipeline;
        if(configured==null||!Set.of("FENCE_PENDING","START_PENDING").contains(grant.committed().phase()))
            throw new Conflict("HANDOFF_TARGET_FENCE_REQUEST_CHANGED");
        return configured;
    }
    private void requireEvidenceRecipient(ManagedRecipientImport.Grant grant)throws Exception{
        ensureOpen();
        HandoffPreparations.Plan plan=grant.committed();
        HandoffPreparations.WriterCommit commit=plan.writerCommit();
        HandoffPreparations.Binding candidate=plan.evidence().candidate();
        if(config.cluster==null||!config.cluster.sharedTasks||!config.cluster.executes()
                ||!candidate.node().equals(nodeId())||!grant.authority().equals(registry.globalTaskIdentity)
                ||!candidate.directory().equals(registry.ownerDirectoryIdentity))throw new ControlStore.Fenced();
        if(commit==null||!HandoffPreparations.evidenceEligible(plan))
            throw new Conflict("HANDOFF_RECIPIENT_PROJECTION_REQUIRED");
        Control local=registry.tasks.get(plan.task());
        Entry entry=entries.get(plan.task());
        var expected=new ManagedRecipientImport.Receipt(plan.id(),commit.configurationSha256(),commit.stagingSha256());
        if(local==null||entry==null||!expected.equals(local.recipientImport)||!"STOPPED".equals(local.desired)
                ||entry.worker!=null&&entry.worker.alive()||entry.projectionPending
                ||!commit.revision().equals(local.revision)||!commit.configuration().equals(local.configurationVersion)
                ||!grant.successorYaml().equals(versions.read(plan.task(),local.configurationVersion,local.configurationHash).yaml))
            throw new Conflict("HANDOFF_RECIPIENT_LOCAL_CONFIGURATION_CHANGED");
        if(!Files.notExists(reports(plan.task()),LinkOption.NOFOLLOW_LINKS))throw new Conflict("HANDOFF_ADOPTED_PATH_OCCUPIED");
    }
    private ManagedRecipientImport.Receipt projectStoppedRecipient(Entry entry,ManagedRecipientImport.Receipt receipt){
        project(entry);
        if(entry.projectionPending)throw new Conflict("HANDOFF_RECIPIENT_PROJECTION_PENDING");
        return receipt;
    }
    synchronized void requireLocalHandoffSettled(String task){
        if(retiredOwners.contains(task))throw new Conflict("HANDOFF_ORIGINAL_RETIRED");
        Control control=registry.tasks.get(task);
        if(control!=null&&control.recipientImport!=null&&control.recipientStart==null)throw new Conflict("HANDOFF_RECIPIENT_IMPORT_REQUIRED");
    }
    synchronized void retainRetiredOwners(Set<String> tasks){
        ensureOpen();
        for(String id:tasks){
            Entry entry=require(id);Control control=registry.tasks.get(id);
            if(!"STOPPED".equals(control.desired)||entry.worker!=null&&entry.worker.alive()
                    ||control.operations.stream().anyMatch(op->"PENDING".equals(op.status)))
                throw new Conflict("HANDOFF_ORIGINAL_WORKER_CHANGED");
        }
        retiredOwners.clear();retiredOwners.addAll(tasks);
    }
    synchronized Map<String,String> ownerRecipientStarts(){
        Map<String,String> local=new HashMap<>();
        for(var item:registry.tasks.entrySet())if(item.getValue().recipientImport!=null)
            local.put(item.getKey(),item.getValue().recipientStart);
        return local;
    }
    synchronized String projectStartedRecipient(ManagedRecipientImport.Grant grant)throws Exception{
        ensureOpen();
        HandoffPreparations.Plan plan=grant.committed();
        if(!HandoffPreparations.workerAdmitted(plan)||!grant.authority().equals(registry.globalTaskIdentity)
                ||!nodeId().equals(plan.evidence().candidate().node())
                ||!registry.ownerDirectoryIdentity.equals(plan.evidence().candidate().directory()))throw new ControlStore.Fenced();
        var commit=plan.writerCommit();
        Control task=registry.tasks.get(plan.task());
        var expected=new ManagedRecipientImport.Receipt(plan.id(),commit.configurationSha256(),commit.stagingSha256());
        if(task==null||!expected.equals(task.recipientImport)||!commit.configuration().equals(task.configurationVersion)
                ||!grant.successorYaml().equals(versions.read(plan.task(),task.configurationVersion,task.configurationHash).yaml))
            throw new Conflict("HANDOFF_RECIPIENT_LOCAL_CONFIGURATION_CHANGED");
        String request=plan.workerStart().id();
        if(task.recipientStart!=null){
            if(!request.equals(task.recipientStart))throw new Conflict("HANDOFF_WORKER_START_REQUEST_CHANGED");
            return request;
        }
        requireEvidenceRecipient(grant);
        Registry next=copy();Control projected=next.tasks.get(plan.task());projected.recipientStart=request;projected.desired="RUNNING";
        AuditStore.Event event=new AuditStore.Event();event.kind="HANDOFF_WORKER_START_PROJECTED";event.taskId=plan.task();
        event.actorId=plan.workerStart().actor();event.actorRole="ADMIN";event.clientRequestHash=AuditStore.hash(request);event.status="RUNNING_REQUESTED";
        next.auditOutbox.add(event);
        persist(next);
        return request;
    }
    synchronized Map<String,String> ownerDocuments(){ensureOpen();if(!invalid.isEmpty()||!entries.keySet().equals(registry.tasks.keySet()))throw new Conflict("OWNER_LOCAL_CONFIGURATION_INVALID");Map<String,String> result=new LinkedHashMap<>();for(Map.Entry<String,Entry> item:entries.entrySet())result.put(item.getKey(),item.getValue().config.workerYaml);return result;}
    private void bindSharedAccess()throws Exception{
        Map<String,Object> localHead=audit.page(0,0,1),anchor=new LinkedHashMap<>();anchor.put("storeId",localHead.get("storeId"));anchor.put("lastSequence",localHead.get("lastSequence"));anchor.put("lastHash",localHead.get("lastHash"));
        sharedAccess=new SharedAccessStore(config,registry.accounts==null?configuredAccounts:registry.accounts,registry.sharedAccessIdentity,anchor);
        Registry bound=copy();bound.version=Math.max(3,bound.version);bound.sharedAccessIdentity=sharedAccess.identity;bound.sharedClusterId=config.cluster.id;writeRegistry(bound);
    }
    private static boolean uuid(String value){try{return value!=null&&UUID.fromString(value).toString().equals(value);}catch(IllegalArgumentException invalid){return false;}}
    SharedAccessStore sharedAccess(){if(sharedAccess==null)throw new Conflict("SHARED_ACCESS_REQUIRED");return sharedAccess;}
    synchronized String globalTaskIdentity(){return registry.globalTaskIdentity;}
    synchronized String ownerDirectoryIdentity()throws IOException{
        Path file=statePath.getParent().resolve("owner-directory-id");if(Files.isSymbolicLink(file))throw new IOException("OWNER_DIRECTORY_INVALID");String id;
        if(Files.exists(file))id=new String(PrivateFiles.read(file,64),StandardCharsets.US_ASCII).trim();
        else{if(registry.version==4)throw new IOException("OWNER_DIRECTORY_REQUIRED");id=UUID.randomUUID().toString();PrivateFiles.write(file,id.getBytes(StandardCharsets.US_ASCII));}
        if(!uuid(id)||registry.version==4&&!id.equals(registry.ownerDirectoryIdentity))throw new IOException("OWNER_DIRECTORY_INVALID");return id;
    }
    synchronized void bindGlobal(String identity,String directory)throws Exception{
        if(config.cluster==null||!config.cluster.sharedTasks||!uuid(identity)||!uuid(directory))throw new Conflict("GLOBAL_TASK_AUTHORITY_REQUIRED");
        if(registry.version==4&&(!identity.equals(registry.globalTaskIdentity)||!directory.equals(registry.ownerDirectoryIdentity)))throw new Conflict("GLOBAL_TASK_IDENTITY_CHANGED");
        if(registry.version<4&&!entries.isEmpty())throw new Conflict("GLOBAL_TASK_IMPORT_REQUIRED");Registry next=copy();next.version=4;next.globalTaskIdentity=identity;next.globalNodeId=config.cluster.nodeId;next.ownerDirectoryIdentity=directory;writeRegistry(next);
    }
    @FunctionalInterface
    interface StoppedTaskOperation<T> {
        T apply(TaskDefinition definition) throws Exception;
    }

    <T> T withStoppedRatisTask(String id, AccessControl.Principal actor, StoppedTaskOperation<T> operation)
            throws Exception {
        Entry entry;
        synchronized (this) {
            requireRatisHandoffActor(id, actor);
            entry = require(id);
            Control state = registry.tasks.get(id);
            if (!"STOPPED".equals(state.desired) || entry.worker != null
                    || state.operations.stream().anyMatch(op -> "PENDING".equals(op.status))) {
                throw new Conflict("HANDOFF_RECIPIENT_MUST_BE_STOPPED");
            }
            if (!entry.busy.compareAndSet(false, true)) throw new Conflict("TASK_BUSY");
            entry.ratisHandoff = true;
        }
        try {
            return operation.apply(entry.config);
        } finally {
            synchronized (this) {
                entry.ratisHandoff = false;
                entry.busy.set(false);
            }
        }
    }

    synchronized void requireRatisHandoffActor(String id, AccessControl.Principal actor) {
        ensureOpen();
        if (config.cluster == null || config.cluster.ratis == null) {
            throw new NoSuchElementException("TASK_NOT_FOUND");
        }
        currentActor(actor);
        if (actor == null || !actor.administers() || !actor.task(id) || !nodeAllowed(actor)) {
            throw new SecurityException("FORBIDDEN");
        }
        require(id);
    }

    boolean accessReady(){return sharedAccess==null||sharedAccess.ready();}

    void checkAccessAuthority() {
        if (sharedAccess != null) sharedAccess.accounts();
        if (ratisAccess != null) {
            ratisAccess.accounts();
            if (!ratisAccessPinned) {
                try {
                    PrivateFiles.write(statePath.getParent().resolve("ratis-managed-access"),
                            config.cluster.id.getBytes(StandardCharsets.UTF_8));
                    ratisAccessPinned = true;
                } catch (IOException failure) {
                    throw new ControlStore.Unavailable(failure);
                }
            }
        }
    }

    void bindRatisManagedAccess(RatisManagedAccess authority) {
        ratisAccess = Objects.requireNonNull(authority);
    }

    boolean ratisSetupRequired() {
        return ratisAccess != null && ratisAccess.accounts() == null;
    }

    boolean ratisManagedAccess() {
        return config.ratisManagedAccess();
    }

    void claimRatisAccess(String code, String id, String password) throws Exception {
        ratisAccess.claim(code, id, password);
    }

    AccessControl.Principal authenticatePassword(String id, String password) {
        return ratisAccess.authenticatePassword(id, password);
    }
    private static ThreadFactory daemon(String name) { return r -> { Thread t=new Thread(r,name);t.setDaemon(true);return t; }; }
    private static boolean validTaskLifecycle(Control state) {
        if ("DELETED".equals(state.desired)) {
            return state.archivedAt != null && state.archivedBy != null && state.deletedAt != null;
        }
        if (state.deletedAt != null) return false;
        if ("ARCHIVED".equals(state.desired)) return state.archivedAt != null && state.archivedBy != null;
        return state.desired != null && Set.of("STOPPED", "RUNNING", "PAUSED").contains(state.desired)
                && state.archivedAt == null && state.archivedBy == null;
    }

    private void load(Path path) {
        try {
            if (Files.isSymbolicLink(path) || !Files.isRegularFile(path)) throw new Conflict("CONFIG_NOT_REGULAR");
            if (Files.size(path)>1024*1024) throw new Conflict("CONFIG_TOO_LARGE");
            byte[] yaml=PrivateFiles.read(path,1024*1024);
            TaskDefinition task=parseTask(new String(yaml,StandardCharsets.UTF_8),path.toAbsolutePath().getParent()); validateTask(task,null);
            Control state=registry.tasks.get(task.jobId);
            if (state==null) { state=new Control();state.desired=config.autoStart?"RUNNING":"STOPPED";registry.tasks.put(task.jobId,state); }
            if (state.fingerprint!=null && !state.fingerprint.equals(task.fingerprint())) throw new Conflict("CONFIG_IDENTITY_CHANGED");
            if (!validTaskLifecycle(state) || state.operations==null || state.revision==null)
                throw new Conflict("CONTROL_STATE_INVALID");
            state.fingerprint=task.fingerprint();Path snapshot=workerDirectory.resolve(task.jobId+".yml");
            PrivateFiles.write(snapshot,task.workerYaml.getBytes(StandardCharsets.UTF_8));entries.put(task.jobId,new Entry(snapshot,path.toAbsolutePath().normalize(),task));
        } catch (Exception e) {
            Map<String,String> row=new LinkedHashMap<>();row.put("file",path.getFileName().toString());row.put("code",safeCode(e));invalid.add(row);
        }
    }
    private Path configurationFile(String name)throws IOException{
        if(name==null||name.isEmpty()||!name.matches(".*\\.ya?ml")||!Paths.get(name).getFileName().toString().equals(name))throw new IOException("CONTROL_STATE_INVALID");Path base=Paths.get(config.tasksDirectory).toAbsolutePath().normalize(),file=base.resolve(name).normalize();if(!base.equals(file.getParent()))throw new IOException("CONTROL_STATE_INVALID");return file;
    }
    private void project(Entry entry){try{byte[] bytes=entry.config.workerYaml.getBytes(StandardCharsets.UTF_8);PrivateFiles.write(entry.configurationFile,bytes);Path snapshot=workerDirectory.resolve(entry.config.jobId+".yml");if(!snapshot.equals(entry.path))PrivateFiles.write(snapshot,bytes);entry.projectionPending=false;}catch(IOException failure){entry.projectionPending=true;}}
    private void loadManaged(String id,Control state,Path file){
        try{if(state.configurationHash==null||!state.configurationHash.matches("[a-f0-9]{64}"))throw new IOException("CONFIG_VERSION_CORRUPT");ConfigurationVersions.Stored stored=versions.read(id,state.configurationVersion,state.configurationHash);TaskDefinition task=parseTask(stored.yaml);if(!id.equals(task.jobId)||state.fingerprint==null||!state.fingerprint.equals(task.fingerprint()))throw new Conflict("CONFIG_IDENTITY_CHANGED");if(!validTaskLifecycle(state)||state.operations==null||state.revision==null)throw new Conflict("CONTROL_STATE_INVALID");validateTask(task,null);Entry entry=new Entry(stored.document,file,task);entries.put(id,entry);project(entry);}catch(Exception failure){Map<String,String> row=new LinkedHashMap<>();row.put("file",file.getFileName().toString());row.put("code",safeCode(failure));invalid.add(row);}
    }
    private TaskDefinition parseTask(String yaml)throws Exception{
        return parseTask(yaml,Paths.get(config.tasksDirectory));
    }
    private TaskDefinition parseTask(String yaml,Path directory)throws Exception{
        String expected=config.cluster != null && config.cluster.executes()
                && (config.cluster.sharedTasks || config.cluster.ratis != null) ? config.cluster.nodeId : null;
        return parseTask(yaml,directory,expected);
    }
    private TaskDefinition parseTask(String yaml,Path directory,String expectedOwner)throws Exception{
        try{TaskWorker.Jvm.environment(config.workerEnvironment(),yaml,config.protectedEnvironment,config.workerSecretReferences);}
        catch(IllegalArgumentException denied){
            String code=denied.getMessage();
            throw new Conflict(code!=null&&code.matches("WORKER_SECRET_[A-Z_]{1,50}")?code:"WORKER_ENVIRONMENT_DENIED");
        }
        return TaskDefinition.parse(yaml,directory,Paths.get(config.dataDirectory),expectedOwner,config.workerEnvironment()::get);
    }
    private boolean strictRatisKafka() {
        return config.cluster != null && config.cluster.ratis != null && config.cluster.ratis.fixedKafkaRoutes;
    }

    private void validateTask(TaskDefinition task,String replacing) throws Exception {
        task.validate();
        if (task.pipeline.journal.replicateLocalJournal && config.dataReplicaWorker == null) {
            throw new Conflict("DATA_REPLICA_PROFILE_REQUIRED");
        }
        boolean ratisKafkaAuthority = config.cluster != null && config.cluster.ratis != null
                && config.cluster.ratis.commandKey != null && config.kafkaPhysicalOwnershipEvidence;
        if(task.pipeline!=null&&task.pipeline.kafkaHistoryFromFirstSend
                && (config.cluster==null || !config.cluster.sharedTasks && !ratisKafkaAuthority))
            throw new Conflict("KAFKA_HISTORY_ORIGIN_MANAGED_GRANT_REQUIRED");
        if (strictRatisKafka() && task.pipeline.targets.stream()
                .anyMatch(target -> target.product == TargetProduct.KAFKA
                        && (!task.pipeline.kafkaHistoryFromFirstSend || target.messaging.physicalTopic == null))) {
            throw new Conflict("RATIS_FIXED_KAFKA_PROFILE_REQUIRED");
        }
        if (!task.jobId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")) throw new Conflict("TASK_ID_INVALID");
        if (replacing == null && !deleted(task.jobId)
                && entries.keySet().stream().filter(id -> !deleted(id)).count() >= config.maxTasks)
            throw new Conflict("TASK_LIMIT");
        for (Entry entry:entries.values()) {
            TaskDefinition other=entry.config;
            if (other.jobId.equals(replacing)) continue;
            if (other.jobId.equals(task.jobId)) throw new Conflict("TASK_EXISTS");
            if (other.overlaps(task))
                throw new Conflict("DESTINATION_OVERLAP");
            if("MYSQL".equals(other.sourceType())&&"MYSQL".equals(task.sourceType())&&other.source.serverId==task.source.serverId
                    &&other.endpoints().stream().anyMatch(a->task.endpoints().stream().anyMatch(b->a.host.equalsIgnoreCase(b.host)&&a.port==b.port)))
                throw new Conflict("REPLICATION_SERVER_ID_COLLISION");
        }
    }
    private Registry copy() throws IOException { return Model.JSON.readValue(Model.JSON.writeValueAsBytes(registry),Registry.class); }
    private void persist(Registry next) throws IOException {
        if(registry!=null&&next!=registry)for(Map.Entry<String,Control> task:next.tasks.entrySet()){
            Control previous=registry.tasks.get(task.getKey());
            for(Operation operation:task.getValue().operations){
                Operation old=previous==null?null:previous.operations.stream().filter(item->Objects.equals(item.id,operation.id)).findFirst().orElse(null);
                if(old!=null&&Objects.equals(old.status,operation.status))continue;
                AuditStore.Event event=new AuditStore.Event();event.kind="OPERATION_COMMITTED";event.taskId=task.getKey();event.action=operation.action;event.status=operation.status;event.code=operation.code;event.actorId=operation.actorId;event.actorRole=operation.actorRole;event.operationHash=AuditStore.hash(operation.id);event.clientRequestHash=event.operationHash;next.auditOutbox.add(event);
                if(operation.captureExclusion!=null){event.subjectId=operation.id;event.operationHash=operation.captureExclusion.planHash;}
                else if(operation.mysqlDdlPlanHash!=null){event.subjectId=operation.id;event.operationHash=operation.mysqlDdlPlanHash;}
                else if(operation.postgresTruncatePlanHash!=null){event.subjectId=operation.id;event.operationHash=operation.postgresTruncatePlanHash;}
                else if(operation.oracleColumnPlanHash!=null){event.subjectId=operation.id;event.operationHash=operation.oracleColumnPlanHash;}
                else if(operation.validation!=null)event.subjectId=operation.validation.reportId;
                else if(operation.validationRetention!=null)event.subjectId=operation.validationRetention.reportId();
                else if(operation.validationArchive!=null){
                    event.subjectId=operation.validationArchive.reportId();
                    if(operation.result.get("hash") instanceof String hash)event.operationHash=hash;
                }
                else if(operation.repair!=null){event.subjectId=operation.repair.planId;if(operation.repair.approvedHash!=null)event.operationHash=operation.repair.approvedHash;else if(operation.result.get("hash") instanceof String)event.operationHash=(String)operation.result.get("hash");}
                else if(operation.gapPlanId!=null){event.subjectId=operation.gapPlanId;if(operation.result.get("hash") instanceof String)event.operationHash=(String)operation.result.get("hash");}
                else if(operation.skipPlanId!=null){event.subjectId=operation.skipPlanId;if(operation.result.get("hash") instanceof String)event.operationHash=(String)operation.result.get("hash");}
                else if(operation.failureEvidenceId!=null){event.subjectId=operation.failureEvidenceId;if(operation.result.get("hash") instanceof String)event.operationHash=(String)operation.result.get("hash");}
                else if(Arrays.asList("VALIDATE_CANCEL","REPAIR_CANCEL","GAP_VERIFY_CANCEL","RECOVERY_CANCEL").contains(operation.action))event.subjectId=(String)operation.result.get("subjectId");
            }
        }
        writeRegistry(next);
        try{flushAudit();}catch(AuditStore.Unavailable failure){auditProblem="AUDIT_UNAVAILABLE";}
    }
    private void writeRegistry(Registry next)throws IOException{PrivateFiles.write(statePath,Model.JSON.writerWithDefaultPrettyPrinter().writeValueAsBytes(next));registry=next;}
    private void appendAudit(AuditStore.Event event)throws AuditStore.Unavailable{audit.append(event);if(sharedAccess!=null)sharedAccess.append(event);}
    BrowserSessions.Store sessionStore(){return sharedAccess==null?new BrowserSessions.MemoryStore(config.sessions.maximum):sharedAccess.sessions();}
    private void flushAudit()throws AuditStore.Unavailable{
        try{while(!registry.auditOutbox.isEmpty()){
            appendAudit(registry.auditOutbox.get(0));Registry drained=copy();drained.auditOutbox.remove(0);writeRegistry(drained);
        }auditProblem=null;}catch(Exception failure){auditProblem="AUDIT_UNAVAILABLE";throw failure instanceof AuditStore.Unavailable?(AuditStore.Unavailable)failure:new AuditStore.Unavailable(failure);}
    }
    synchronized AuditStore.Event auditBegin(String action,String task,AccessControl.Principal actor,String peer,String request)throws AuditStore.Unavailable{
        flushAudit();AuditStore.Event event=new AuditStore.Event();event.kind="HTTP_BEGIN";event.correlation=event.id;event.action=action;event.taskId=entries.containsKey(task)?task:null;event.peer=peer;
        if(actor!=null){event.actorId=actor.id;event.actorRole=actor.role.name();}
        if(request!=null)event.clientRequestHash=AuditStore.hash(request);appendAudit(event);return event;
    }
    synchronized void auditComplete(AuditStore.Event begin,int status,String code)throws AuditStore.Unavailable{
        AuditStore.Event event=new AuditStore.Event();event.kind="HTTP_END";event.correlation=begin.correlation;event.action=begin.action;event.taskId=begin.taskId;event.peer=begin.peer;event.actorId=begin.actorId;event.actorRole=begin.actorRole;event.clientRequestHash=begin.clientRequestHash;event.httpStatus=status;event.status=status>=400?"REJECTED":"RESPONSE_PREPARED";event.code=code!=null&&code.matches("[A-Z0-9_]{1,120}")?code:null;appendAudit(event);
    }
    synchronized Map<String,Object> auditPage(long after,long through,int limit)throws AuditStore.Unavailable{
        flushAudit();Map<String,Object> page=sharedAccess==null?audit.page(after,through,limit):sharedAccess.auditPage(after,through,limit);page.put("pendingOperations",registry.auditOutbox.size());page.put("problem",auditProblem);return page;
    }
    Map<String, Object> localAuditPage(long after, int limit) throws AuditStore.Unavailable {
        return audit.page(after, 0, limit);
    }
    private AccountDirectory.State accounts() {
        if (config.ratisManagedAccess()) {
            if (ratisAccess == null) throw new ControlStore.Unavailable();
            var current = ratisAccess.accounts();
            return current == null ? configuredAccounts : current;
        }
        return sharedAccess != null ? sharedAccess.accounts() : registry.accounts == null ? configuredAccounts : registry.accounts;
    }
    private void verifyAccessAnchor()throws Exception{
        Map<String,Object> anchor=audit.accessAnchor();AccountDirectory.State state=registry.accounts;long version=((Number)anchor.get("version")).longValue();
        if(state==null){if(version!=0)throw new IOException("ACCOUNT_STATE_REQUIRED");}
        else if(version!=state.version||!Objects.equals(anchor.get("identity"),state.identity)||!Objects.equals(anchor.get("revision"),state.revision))throw new IOException("ACCOUNT_AUDIT_ANCHOR_MISMATCH");
    }
    synchronized AccessControl.Principal authenticate(String header){return AccountDirectory.authenticate(accounts(),header);}
    synchronized AccessControl.Principal oidcPrincipal(AccountDirectory.ExternalIdentity identity){
        return AccountDirectory.externalPrincipal(accounts(),identity);
    }
    synchronized boolean sessionCurrent(AccessControl.Principal actor){
        AccountDirectory.State state=accounts();AccountDirectory.User user=state.users.get(actor.id);
        return user!=null&&user.enabled&&!user.deleted&&Objects.equals(actor.authorizationRevision,state.revision);
    }
    synchronized Map<String,Object> accountView(AccessControl.Principal actor){
        AccountDirectory.State state=accounts();
        AccountDirectory.current(state,actor);
        if(actor==null||!actor.administers())throw new SecurityException("FORBIDDEN");
        Map<String,Object> view=AccountDirectory.view(state);
        view.put("authority",sharedAccess==null&&ratisAccess==null?"LOCAL":"SHARED");
        return accountProfile(view);
    }
    private Map<String,Object> accountProfile(Map<String,Object> view){
        if (ratisAccess != null) {
            view.put("passwordManagement",true);
            view.put("oidcConfiguration",config.sessions.secureCookie && config.sessions.publicOrigin != null);
        }
        String issuer = externalIdentityIssuer();
        if (issuer != null) view.put("externalIdentityIssuer",issuer);
        return view;
    }

    RatisManagedAccess.Provider ratisProvider() {
        return ratisAccess == null ? null : ratisAccess.provider();
    }

    Map<String,Object> configureRatisProvider(com.fasterxml.jackson.databind.JsonNode body,String request,
                                              AccessControl.Principal actor) throws Exception {
        if (ratisAccess == null) throw new Conflict("RATIS_MANAGED_ACCESS_REQUIRED");
        return withOidcRoutes(ratisAccess.configureProvider(body,request,actor,config.sessions));
    }

    Map<String,Object> ratisProviderView() {
        return withOidcRoutes(RatisManagedAccess.providerView(ratisProvider()));
    }

    private Map<String,Object> withOidcRoutes(Map<String,Object> view) {
        if (config.sessions.publicOrigin != null) {
            view.put("callbackUrl",config.sessions.publicOrigin + OidcBrowserLogin.CALLBACK);
            view.put("backChannelLogoutUrl",config.sessions.publicOrigin + OidcBrowserLogin.BACK_CHANNEL_LOGOUT);
        }
        return view;
    }

    private String externalIdentityIssuer() {
        if (config.oidc != null) return config.oidc.issuer;
        var provider = ratisProvider();
        return provider != null && provider.enabled() ? provider.settings().issuer : null;
    }

    synchronized Map<String,Object> mutateAccounts(String action,String id,com.fasterxml.jackson.databind.JsonNode body,String request,AccessControl.Principal actor)throws Exception{
        if(("EXTERNAL_BIND".equals(action)||"EXTERNAL_REVOKE".equals(action))&&sharedAccess==null&&ratisAccess==null)
            throw new Conflict("SHARED_ACCESS_REQUIRED");
        if ("EXTERNAL_BIND".equals(action)) {
            String issuer = externalIdentityIssuer();
            if (issuer == null || !issuer.equals(body.path("issuer").textValue())) {
                throw new IllegalArgumentException("ACCOUNT_EXTERNAL_ISSUER_UNTRUSTED");
            }
        }
        flushAudit();
        if (ratisAccess != null) return accountProfile(ratisAccess.mutate(action,id,body,request,actor));
        if(sharedAccess!=null)return accountProfile(sharedAccess.mutate(action,id,body,request,actor));if(body.hasNonNull("nodeIds"))throw new IllegalArgumentException("ACCOUNT_NODE_SCOPE_SHARED_REQUIRED");verifyAccessAnchor();AccountDirectory.Change change=AccountDirectory.mutate(accounts(),action,id,body,request,actor);
        if(!change.replayed){Registry next=copy();next.version=2;next.accounts=change.state;next.auditOutbox.add(change.audit);persist(next);flushAudit();verifyAccessAnchor();}
        Map<String,Object> result=AccountDirectory.view(accounts());result.put("replayed",change.replayed);result.put("subjectId",change.userId);return result;
    }
    public static void recoverAccess(PlatformConfig config,String id)throws Exception{
        if (config.ratisManagedAccess()) throw new Conflict("RATIS_SHARED_ACCOUNT_RECOVERY_REQUIRED");
        try(TaskService service=new TaskService(config,new TaskBackend.Database(),TaskWorker.Jvm::new,false)){service.recoverAccount(id);}
    }
    public static void recoverRatisAccess(PlatformConfig config, String id, String code, String password) throws Exception {
        if (!config.ratisManagedAccess() || config.cluster.ratis.recoveryCodeSha256 == null
                || !Files.isRegularFile(Path.of(config.dataDirectory).resolve("ratis-managed-access"), LinkOption.NOFOLLOW_LINKS)) {
            throw new Conflict("RATIS_SHARED_ACCOUNT_RECOVERY_REQUIRED");
        }
        try (TaskService local = new TaskService(config,new TaskBackend.Database(),TaskWorker.Jvm::new,false);
             RatisNodeDirectory nodes = new RatisNodeDirectory(config.cluster, Path.of(config.dataDirectory));
             RatisTaskCommands commands = new RatisTaskCommands(local, nodes, () -> { throw new ControlStore.Fenced(); },
                     config.cluster, local.ownerDirectoryIdentity())) {
            var authority = new RatisManagedAccess(nodes.controlStore(), commands, config.cluster);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (true) {
                try {
                    authority.recover(code,id,password);
                    return;
                } catch (ControlStore.Unavailable unavailable) {
                    if (System.nanoTime() >= deadline) throw unavailable;
                    Thread.sleep(150);
                }
            }
        }
    }

    private synchronized void recoverAccount(String id)throws Exception{
        AccountDirectory.User seed=configuredAccounts.users.get(id);if(seed==null||seed.role!=PlatformConfig.Role.ADMIN)throw new IllegalArgumentException("ACCOUNT_RECOVERY_ADMIN_REQUIRED");
        if(sharedAccess!=null){sharedAccess.recover(id,seed);return;}
        flushAudit();verifyAccessAnchor();AccountDirectory.State current=accounts(),state=Model.JSON.readValue(Model.JSON.writeValueAsBytes(current),AccountDirectory.State.class);state.managed=true;if(state.identity==null)state.identity=UUID.randomUUID().toString();state.version=current.version+1;state.revision=UUID.randomUUID().toString();AccountDirectory.User restored=Model.JSON.readValue(Model.JSON.writeValueAsBytes(seed),AccountDirectory.User.class);restored.enabled=true;restored.deleted=false;restored.updatedAt=Instant.now().toString();state.users.put(id,restored);AccountDirectory.validate(state);
        Registry next=copy();next.version=2;next.accounts=state;AuditStore.Event event=AccountDirectory.event(state,"RECOVER",id,null);event.actorId="offline-recovery";next.auditOutbox.add(event);persist(next);flushAudit();verifyAccessAnchor();
    }
    String nodeId(){return config.cluster==null?null:config.cluster.nodeId;}
    boolean skipRecoveryEnabled(){return config.cluster==null||!config.cluster.sharedTasks||config.cluster.recoverySkip;}
    boolean commitRecoveryEnabled(){return config.cluster==null||!config.cluster.sharedTasks||config.cluster.recoveryCommit;}
    boolean failureReviewEnabled(){return config.cluster==null||!config.cluster.sharedTasks||config.cluster.recoveryReview;}
    String nodeRole(){return config.cluster==null?"CONTROLLER_WORKER":config.cluster.roleName();}
    boolean nodeAllowed(AccessControl.Principal actor){return actor==null||actor.node(nodeId());}
    synchronized AccessControl.Principal currentPrincipal(AccessControl.Principal supplied){
        if(supplied==null||supplied.authorizationRevision==null)throw new SecurityException("FORBIDDEN");
        AccountDirectory.State state=accounts();AccountDirectory.current(state,supplied);AccountDirectory.User user=state.users.get(supplied.id);
        if(user==null||!user.enabled||user.deleted)throw new SecurityException("FORBIDDEN");
        return new AccessControl.Principal(user.id,user.role,user.taskIds,state.revision,user.nodeIds);
    }
    private void currentActor(AccessControl.Principal actor){AccountDirectory.current(accounts(),actor);if(!nodeAllowed(actor))throw new SecurityException("FORBIDDEN");}
    private static String digest(String value) throws Exception {
        byte[] hash=MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));StringBuilder s=new StringBuilder();
        for(byte b:hash)s.append(String.format("%02x",b&255));return s.toString();
    }
    private static void requestId(String id) {
        if (id==null || !id.matches("[A-Za-z0-9_-]{8,128}")) throw new IllegalArgumentException("REQUEST_ID_REQUIRED");
    }
    private Receipt replay(String id,String signature,AccessControl.Principal actor) {
        Receipt receipt=registry.requests.get(id);
        if(receipt!=null && !receipt.signature.equals(signature))throw new Conflict("REQUEST_ID_REUSED");
        if(receipt!=null&&receipt.actorId!=null&&(actor==null||!receipt.actorId.equals(actor.id)||!Objects.equals(receipt.actorRole,actor.role.name())))throw new Conflict("REQUEST_IDENTITY_CHANGED");return receipt;
    }
    private void receipt(Registry next,String request,String task,String signature,AccessControl.Principal actor) {
        Receipt value=new Receipt(task,signature);if(actor!=null){value.actorId=actor.id;value.actorRole=actor.role.name();}next.requests.put(request,value);
        Iterator<String> requests=next.requests.keySet().iterator();while(next.requests.size()>500&&requests.hasNext()){String id=requests.next();if(!ownerRequests.contains(id))requests.remove();}
    }
    private static String actionSignature(String id,String action,String revision,long errorCount,String subscription,ValidationRequest validation,RepairRequest repair,CommitRequest commit,SkipRequest skip,GapVerificationRequest gap,CompensationRequest compensation,CorrectionRequest correction,String captureDigest,CaptureExclusionRequest captureExclusion)throws Exception{
        // Jackson may restore Set fields as HashSet; receipt inspection must match command admission's sorted sets.
        if(validation!=null){validation=Model.JSON.readValue(Model.JSON.writeValueAsBytes(validation),ValidationRequest.class);validation.validate("VALIDATE_RETRY".equals(action));}
        if(repair!=null){repair=Model.JSON.readValue(Model.JSON.writeValueAsBytes(repair),RepairRequest.class);repair.validate("REPAIR_EXECUTE".equals(action));}
        if(commit!=null)commit.validate();
        if(skip!=null)skip.validate(action);
        if(compensation!=null)compensation.validate(action);
        if(correction!=null)correction.validate(false,true);
        if(gap!=null)gap.validate("GAP_VERIFY_EXECUTE".equals(action));
        return digest(id+"\n"+action+"\n"+revision+"\n"+errorCount+(subscription==null?"":"\n"+subscription)+(validation==null?"":"\n"+io.github.rivomesh.cdc.Codec.encode(validation))+(repair==null?"":"\n"+io.github.rivomesh.cdc.Codec.encode(repair))+(commit==null?"":"\n"+io.github.rivomesh.cdc.Codec.encode(commit))+(skip==null?"":"\n"+io.github.rivomesh.cdc.Codec.encode(skip))+(gap==null?"":"\n"+io.github.rivomesh.cdc.Codec.encode(gap))+(compensation==null?"":"\n"+io.github.rivomesh.cdc.Codec.encode(compensation))+(correction==null?"":"\n"+io.github.rivomesh.cdc.Codec.encode(correction))+(captureDigest==null?"":"\n"+captureDigest)+(captureExclusion==null?"":"\n"+io.github.rivomesh.cdc.Codec.encode(captureExclusion)));
    }
    private static String configurationSignature(String id,String revision,com.fasterxml.jackson.databind.JsonNode document)throws Exception{return digest("EDIT_CONFIG\n"+id+"\n"+revision+"\n"+Model.JSON.writeValueAsString(document));}
    private static String restoreSignature(String id,String revision,String reference)throws Exception{return digest("RESTORE_CONFIG\n"+id+"\n"+revision+"\n"+reference);}
    static final class OwnerReceipt {
        final String phase,code;
        final KafkaRecoveryReview.Observation kafkaReview;
        OwnerReceipt(String phase,String code){this(phase,code,null);}
        OwnerReceipt(String phase,String code,KafkaRecoveryReview.Observation kafkaReview){
            this.phase=phase;this.code=code;this.kafkaReview=kafkaReview;
        }
    }
    synchronized void pinOwnerRequest(String id){ensureOpen();requestId(id);if(!ownerRequests.contains(id)&&ownerRequests.size()>=config.maxTasks*2)throw new Conflict("OWNER_RECEIPT_CAPACITY");ownerRequests.add(id);}
    synchronized void releaseOwnerRequest(String id){ownerRequests.remove(id);}
    synchronized TaskRequest prepareOwnerRequest(TaskRequest supplied)throws Exception{
        ensureOpen();TaskRequest request=supplied.snapshot();if(!request.mutation())throw new IllegalArgumentException("OWNER_MUTATION_REQUIRED");
        if(request.kind!=TaskRequest.Kind.CREATE){require(request.taskId);request.revision=registry.tasks.get(request.taskId).revision;}return request;
    }
    synchronized TaskDefinition ownerResources(TaskRequest request)throws Exception{
        String yaml;if(request.kind==TaskRequest.Kind.CREATE)yaml=request.yaml;else if(request.kind==TaskRequest.Kind.CONFIG_UPDATE)yaml=new com.fasterxml.jackson.databind.ObjectMapper(new com.fasterxml.jackson.dataformat.yaml.YAMLFactory()).writeValueAsString(request.document);else return null;
        TaskDefinition definition=parseTask(yaml);definition.validate();return definition;
    }
    synchronized OwnerReceipt ownerReceipt(TaskRequest supplied,String actorId,String actorRole)throws Exception{
        ensureOpen();TaskRequest request=supplied.snapshot();Receipt receipt=registry.requests.get(request.requestId);if(receipt==null)return null;
        String signature=ownerReceiptSignature(request);
        if(!Objects.equals(signature,receipt.signature)||!Objects.equals(request.taskId,receipt.taskId)||!Objects.equals(actorId,receipt.actorId)||!Objects.equals(actorRole,receipt.actorRole))throw new Conflict("OWNER_RECEIPT_MISMATCH");
        if (!TaskRequest.DELETE_ARCHIVED_TASK.equals(request.action) || !deleted(request.taskId)) require(request.taskId);
        return ownerOutcome(request.taskId,request.requestId,request.kind);
    }
    static String ownerReceiptSignature(TaskRequest request)throws Exception{
        return switch(request.kind){
            case CREATE->digest("CREATE\n"+request.yaml);
            case CONFIG_UPDATE->configurationSignature(request.taskId,request.revision,request.document);
            case RESTORE->restoreSignature(request.taskId,request.revision,request.reference);
            case ACTION->{
                if(request.recoveryCancel())yield recoveryCancelSignature(request);
                if(request.validationMaintenance())yield validationMaintenanceSignature(request);
                yield actionSignature(request.taskId,request.action,request.revision,request.errorCount,request.subscriptionId,request.validation,request.repair,request.commit,request.skip,request.gap,request.compensation,request.correction,request.captureDigest(),request.captureExclusion);
            }
            default->throw new IllegalArgumentException("OWNER_MUTATION_REQUIRED");
        };
    }
    private OwnerReceipt ownerOutcome(String task,String request,TaskRequest.Kind kind){
        if(kind==TaskRequest.Kind.CREATE)return new OwnerReceipt("SUCCEEDED","TASK_CREATED");
        if(kind==TaskRequest.Kind.CONFIG_UPDATE||kind==TaskRequest.Kind.RESTORE)return new OwnerReceipt("SUCCEEDED","CONFIG_UPDATED");
        for(Operation operation:registry.tasks.get(task).operations)if(request.equals(operation.id))return new OwnerReceipt(
                "PENDING".equals(operation.status)?"ACCEPTED":operation.status,
                operation.code==null?"LOCAL_OPERATION_ACCEPTED":operation.code,operation.kafkaReview);
        return new OwnerReceipt("UNKNOWN","OWNER_OPERATION_EVIDENCE_REQUIRED");
    }

    synchronized Map<String, Object> ownerFailureSummary(String task, String request) {
        require(task);
        for (var operation : registry.tasks.get(task).operations) {
            if (!request.equals(operation.id) || !"FAILURE_REVIEW".equals(operation.action)
                    || !"SUCCEEDED".equals(operation.status)) continue;
            var summary = new LinkedHashMap<>(operation.result);
            summary.remove("code");
            summary.remove("checkpointObservation");
            summary.remove("checkpointProblem");
            if (operation.failureEvidenceId != null && operation.failureEvidenceId.equals(summary.get("id"))
                    && task.equals(summary.get("taskId")) && summary.get("hash") instanceof String hash
                    && hash.matches("[a-f0-9]{64}")) return summary;
        }
        throw new Conflict("FAILURE_EVIDENCE_NOT_FOUND");
    }
    public synchronized Map<String,Object> create(String yaml,String request) throws Exception {
        return create(yaml,request,null);
    }
    synchronized Map<String,Object> create(String yaml,String request,AccessControl.Principal actor) throws Exception {
        return createWithReservation(yaml, request, actor, null);
    }
    synchronized Map<String,Object> createWithReservation(String yaml, String request, AccessControl.Principal actor,
                                                           java.util.function.Consumer<TaskDefinition> reserve) throws Exception {
        if(config.cluster!=null&&!config.cluster.executes())throw new Conflict("OWNER_ROLE_REQUIRED");
        currentActor(actor);
        ensureOpen();requestId(request);
        String signature=digest("CREATE\n"+yaml);Receipt previous=replay(request,signature,actor);
        if(previous!=null&&entries.containsKey(previous.taskId))return view(previous.taskId);
        TaskDefinition task=parseTask(yaml);
        if (deleted(task.jobId)) throw new Conflict("TASK_EXISTS");
        validateTask(task,null);
        Path path=Paths.get(config.tasksDirectory).resolve(task.jobId+".yml").toAbsolutePath();
        if(Files.exists(path))throw new Conflict("CONFIG_FILE_EXISTS");
        if (reserve != null) {
            if (task.workerYaml.getBytes(StandardCharsets.UTF_8).length > 1024 * 1024) throw new IllegalArgumentException("CONFIG_TOO_LARGE");
            reserve.accept(task);
        }
        Control state=new Control();state.fingerprint=task.fingerprint();if(actor!=null){state.createdBy=actor.id;state.createdRole=actor.role.name();state.createdAt=Instant.now().toString();}
        Registry next=copy();next.tasks.put(task.jobId,state);receipt(next,request,task.jobId,signature,actor);
        ConfigurationVersions.Stored stored=versions.create(task.jobId,task.workerYaml,"CREATE",request,actor,null,null);state.configurationVersion=stored.version.id;state.configurationHash=stored.hash;state.configurationFile=path.getFileName().toString();
        // The durable pointer is authoritative, including a crash before either projection is written.
        persist(next);Entry entry=new Entry(stored.document,path,task);entries.put(task.jobId,entry);project(entry);return view(task.jobId);
    }
    Map<String,Object> automaticPlacementProbe(TaskRequest request,AccessControl.Principal actor)throws Exception{
        TaskDefinition candidate;
        synchronized(this){
            ensureOpen();currentActor(actor);
            if(!request.placementProbe()||actor==null||!actor.administers()||!actor.task(request.taskId)
                    ||!actor.node(nodeId())||!nodeId().equals(request.ownerNodeId)||!request.identityHash.equals(AuditStore.hash(request.yaml)))
                throw new SecurityException("FORBIDDEN");
            candidate=parseTask(request.yaml);
            if(!candidate.jobId.equals(request.taskId)||!AutomaticPlacement.applies(document(candidate)))
                throw new Conflict("PLACEMENT_PROBE_INVALID");
            validateTask(candidate,null);
            if(!Files.notExists(configurationFile(candidate.jobId+".yml"),LinkOption.NOFOLLOW_LINKS))
                throw new Conflict("PLACEMENT_LOCAL_CONFIGURATION_PRESENT");
        }
        AutomaticPlacement.requireWorker(candidate.pipeline,TaskWorker.Jvm.environment(
                config.workerEnvironment(),request.yaml,config.protectedEnvironment,config.workerSecretReferences));
        AutomaticPlacement.probeJournal(candidate.pipeline);
        return AutomaticPlacement.receipt(request);
    }
    private com.fasterxml.jackson.databind.JsonNode document(TaskDefinition task)throws Exception{return new com.fasterxml.jackson.databind.ObjectMapper(new com.fasterxml.jackson.dataformat.yaml.YAMLFactory()).readTree(task.workerYaml);}
    synchronized Map<String,Object> configuration(String id)throws Exception{Entry entry=require(id);Control state=registry.tasks.get(id);Map<String,Object> result=new LinkedHashMap<>();result.put("revision",state.revision);result.put("configurationVersion",state.configurationVersion);result.put("config",documents.redact(document(entry.config),id,state.revision));return result;}
    Map<String, Object> backupRatisNode(String directory, long appliedIndex, TaskRequest request) throws IOException {
        return request.nodeRecoveryRecipient == null
                ? RatisNodeRecoveryBundle.create(config, directory, appliedIndex, request.backupKey)
                : RatisNodeRecoveryBundle.createForRecipient(config, directory, appliedIndex, request.nodeRecoveryRecipient);
    }

    Map<String, String> workerEnvironment() {
        return config.workerEnvironment();
    }

    void requireIndependentBackupKey(String backupKey) {
        if (backupKey.equals(config.cluster.ratis.commandKey)) {
            throw new IllegalArgumentException("RATIS_RECOVERY_BACKUP_KEY_REUSED");
        }
    }

    synchronized Map<String, Object> backupConfiguration(String id, String revision, String key,
                                                         AccessControl.Principal actor) throws Exception {
        ensureOpen();
        currentActor(actor);
        if (!actor.administers() || !actor.task(id)) throw new SecurityException("FORBIDDEN");
        Entry entry = require(id);
        if (!registry.tasks.get(id).revision.equals(revision)) throw new Conflict("REVISION_CHANGED");
        var backup = TaskConfigurationBackup.create(id, entry.config.workerYaml, key);
        var event = new AuditStore.Event();
        event.kind = "CONFIGURATION_BACKUP";
        event.action = "EXPORT_TASK_CONFIGURATION";
        event.taskId = id;
        event.actorId = actor.id;
        event.actorRole = actor.role.name();
        event.status = "RESPONSE_PREPARED";
        appendAudit(event);
        return backup;
    }

    private TaskDefinition candidate(String id,com.fasterxml.jackson.databind.JsonNode supplied,String revision)throws Exception{
        Entry entry=require(id);Control state=registry.tasks.get(id);if(!state.revision.equals(revision))throw new Conflict("REVISION_CHANGED");com.fasterxml.jackson.databind.JsonNode restored=documents.restore(supplied,document(entry.config),id,revision);String yaml=new com.fasterxml.jackson.databind.ObjectMapper(new com.fasterxml.jackson.dataformat.yaml.YAMLFactory()).writeValueAsString(restored);TaskDefinition candidate=parseTask(yaml);if(!id.equals(candidate.jobId))throw new Conflict("CONFIG_TASK_ID_CHANGED");validateTask(candidate,id);return candidate;
    }
    private Map<String,Object> comparison(Entry entry,TaskDefinition next)throws Exception{ManagedWriterDeclaration.requireUnchanged(entry.config.workerYaml,next.workerYaml);Map<String,Object> result=new LinkedHashMap<>();boolean identity=!entry.config.fingerprint().equals(next.fingerprint()),storage=!entry.config.stateIdentity().equals(next.stateIdentity());result.put("migrationRequired",identity||storage);result.put("stateStoreChanged",storage);result.put("changedPaths",ConfigurationDocuments.changes(document(entry.config),document(next)));return result;}
    synchronized Map<String,Object> previewConfiguration(String id,com.fasterxml.jackson.databind.JsonNode supplied,String revision)throws Exception{ensureOpen();TaskDefinition next=candidate(id,supplied,revision);return comparison(require(id),next);}
    synchronized Map<String,Object> updateConfiguration(String id,com.fasterxml.jackson.databind.JsonNode supplied,String revision,String request,AccessControl.Principal actor)throws Exception{
        currentActor(actor);
        ensureOpen();requestId(request);String signature=configurationSignature(id,revision,supplied);if(replay(request,signature,actor)!=null)return view(id);TaskDefinition next=candidate(id,supplied,revision);return commitConfiguration(id,next,revision,request,signature,actor,"EDIT_CONFIG");
    }
    private Map<String,Object> commitConfiguration(String id,TaskDefinition candidate,String revision,String request,String signature,AccessControl.Principal actor,String action)throws Exception{
        Entry entry=require(id);Control current=registry.tasks.get(id);if(!current.revision.equals(revision))throw new Conflict("REVISION_CHANGED");if(current.operations.stream().anyMatch(o->"PENDING".equals(o.status)))throw new Conflict("OPERATION_PENDING");if("RUNNING".equals(current.desired)||entry.worker!=null&&entry.worker.alive())throw new Conflict("CONFIG_STOP_REQUIRED");Map<String,Object> differences=comparison(entry,candidate);if(Boolean.TRUE.equals(differences.get("migrationRequired")))throw new Conflict("CONFIG_MIGRATION_REQUIRED");if(!entry.busy.compareAndSet(false,true))throw new Conflict("TASK_BUSY");
        try{
            if (strictRatisKafka()) {
                KafkaHistoryEnrollments.requireUnchangedRoutes(entry.config.workerYaml, candidate.workerYaml);
                if (!noticeReservations(entry.config).equals(noticeReservations(candidate))) {
                    throw new Conflict("KAFKA_NOTICE_RESERVATION_CREATE_ONLY");
                }
            }
            if(current.configurationVersion!=null)versions.read(id,current.configurationVersion,current.configurationHash);stop(entry);entry.config.closeLocalJournal();String parent=current.configurationVersion,parentHash=current.configurationHash;if(parent==null){ConfigurationVersions.Stored baseline=versions.create(id,entry.config.workerYaml,"IMPORT_BASELINE",null,null,null,null);parent=baseline.version.id;parentHash=baseline.hash;}
            ConfigurationVersions.Stored stored=versions.create(id,candidate.workerYaml,action,request,actor,parent,parentHash);Registry next=copy();Control state=next.tasks.get(id);state.revision=UUID.randomUUID().toString();state.configurationVersion=stored.version.id;state.configurationHash=stored.hash;state.configurationFile=entry.configurationFile.getFileName().toString();Operation op=new Operation();op.id=request;op.action=action;op.status="SUCCEEDED";op.code="CONFIG_UPDATED";op.finishedAt=Instant.now().toString();op.result=differences;if(actor!=null){op.actorId=actor.id;op.actorRole=actor.role.name();}state.operations.add(op);while(state.operations.size()>40)state.operations.remove(0);receipt(next,request,id,signature,actor);persist(next);Entry replacement=new Entry(stored.document,entry.configurationFile,candidate);replacement.database=entry.database;replacement.observedAt=entry.observedAt;replacement.statusAvailable=entry.statusAvailable;replacement.problem=entry.problem;entries.put(id,replacement);project(replacement);return view(id);
        }finally{if(entries.get(id)==entry)entry.busy.set(false);}
    }
    private static Map<String, KafkaNoticePlanning.TopicReservation> noticeReservations(TaskDefinition task) {
        Map<String, KafkaNoticePlanning.TopicReservation> reservations = new TreeMap<>();
        for (var target : task.pipeline.targets) {
            if (target.product != TargetProduct.KAFKA || target.messaging.recoveryNotice == null) continue;
            var notice = target.messaging.recoveryNotice;
            reservations.put(target.id, new KafkaNoticePlanning.TopicReservation(notice.reservationId, task.jobId,
                    target.id, notice.controlTopic, notice.clusterSha256, notice.topicId));
        }
        return reservations;
    }

    private String reference(String id,Control state,ConfigurationVersions.Stored stored){return stored.version.id+"."+documents.signature("history\n"+id+"\n"+state.configurationVersion+"\n"+stored.version.id+"\n"+stored.hash);}
    private ConfigurationVersions.Stored resolveReference(String id,Control state,String reference)throws Exception{
        if(reference==null||reference.length()!=101||reference.charAt(36)!='.')throw new Conflict("CONFIG_HISTORY_CHANGED");ConfigurationVersions.Stored stored=versions.read(id,reference.substring(0,36),null);String expected=reference(id,state,stored);if(!MessageDigest.isEqual(reference.getBytes(StandardCharsets.US_ASCII),expected.getBytes(StandardCharsets.US_ASCII)))throw new Conflict("CONFIG_HISTORY_CHANGED");return stored;
    }
    synchronized Map<String,Object> configurationHistory(String id,String cursor)throws Exception{
        require(id);Control state=registry.tasks.get(id);Map<String,Object> result=new LinkedHashMap<>();List<Map<String,Object>> items=new ArrayList<>();result.put("versions",items);if(state.configurationVersion==null)return result;ConfigurationVersions.Stored stored=cursor==null?versions.read(id,state.configurationVersion,state.configurationHash):resolveReference(id,state,cursor);Set<String> seen=new HashSet<>();
        for(int i=0;stored!=null&&i<20;i++){if(!seen.add(stored.version.id))throw new IOException("CONFIG_VERSION_CORRUPT");ConfigurationVersions.Version v=stored.version;Map<String,Object> item=new LinkedHashMap<>();item.put("version",v.id);item.put("reference",reference(id,state,stored));item.put("createdAt",v.createdAt);item.put("action",v.action);item.put("actorId",v.actorId);item.put("actorRole",v.actorRole);items.add(item);stored=v.parent==null?null:versions.read(id,v.parent,v.parentHash);}
        if(stored!=null)result.put("nextCursor",reference(id,state,stored));return result;
    }
    synchronized Map<String,Object> previewRestoreConfiguration(String id,String selected,String revision)throws Exception{ensureOpen();Entry entry=require(id);Control state=registry.tasks.get(id);if(!state.revision.equals(revision))throw new Conflict("REVISION_CHANGED");ConfigurationVersions.Stored stored=resolveReference(id,state,selected);TaskDefinition candidate=parseTask(stored.yaml);validateTask(candidate,id);return comparison(entry,candidate);}
    synchronized Map<String,Object> restoreConfiguration(String id,String selected,String revision,String request,AccessControl.Principal actor)throws Exception{
        currentActor(actor);
        ensureOpen();requestId(request);String signature=restoreSignature(id,revision,selected);if(replay(request,signature,actor)!=null)return view(id);Entry entry=require(id);Control state=registry.tasks.get(id);if(!state.revision.equals(revision))throw new Conflict("REVISION_CHANGED");ConfigurationVersions.Stored stored=resolveReference(id,state,selected);TaskDefinition candidate=parseTask(stored.yaml);if(!id.equals(candidate.jobId))throw new Conflict("CONFIG_TASK_ID_CHANGED");validateTask(candidate,id);return commitConfiguration(id,candidate,revision,request,signature,actor,"RESTORE_CONFIG");
    }
    private static String recoveryCancelSignature(TaskRequest request)throws Exception{
        return digest("RECOVERY_CANCEL\n"+request.taskId+"\n"+request.revision+"\n"+request.reference);
    }
    synchronized Map<String,Object> cancelRecovery(TaskRequest supplied,AccessControl.Principal actor)throws Exception{
        ensureOpen();
        TaskRequest request=supplied.snapshot();
        if(!request.recoveryCancel())throw new IllegalArgumentException("ACTION_INVALID");
        currentActor(actor);
        if(actor==null||!actor.administers()||!actor.task(request.taskId))throw new SecurityException("FORBIDDEN");
        if(!skipRecoveryEnabled())throw new Conflict("SKIP_DISABLED");
        String signature=recoveryCancelSignature(request);
        if(replay(request.requestId,signature,actor)!=null)return view(request.taskId);
        require(request.taskId);
        Registry next=copy();
        Control task=next.tasks.get(request.taskId);
        if(!task.revision.equals(request.revision))throw new Conflict("REVISION_CHANGED");
        Operation parent=task.operations.stream().filter(op->request.reference.equals(op.id)&&TaskRequest.cancellableRecovery(op.action))
                .findFirst().orElseThrow(()->new Conflict("CANCEL_SCOPE_CHANGED"));
        if(parent.cancelRequested)throw new Conflict("CANCEL_ALREADY_REQUESTED");
        boolean running="PENDING".equals(parent.status);
        parent.cancelRequested=running;
        Operation cancel=new Operation();
        cancel.id=request.requestId;
        cancel.action=request.action;
        cancel.status="SUCCEEDED";
        cancel.code=running?"RECOVERY_CANCEL_REQUESTED":"PARENT_ALREADY_TERMINAL";
        cancel.actorId=actor.id;
        cancel.actorRole=actor.role.name();
        cancel.finishedAt=Instant.now().toString();
        cancel.result.put("subjectId",parent.id);
        task.operations.add(cancel);
        while(task.operations.size()>40)task.operations.remove(0);
        task.revision=UUID.randomUUID().toString();
        receipt(next,request.requestId,request.taskId,signature,actor);
        persist(next);
        AtomicBoolean cancellation=recoveryCancellations.get(request.taskId);
        if(running&&cancellation!=null)cancellation.set(true);
        return view(request.taskId);
    }
    public synchronized Map<String,Object> command(String id,String action,String revision,String request,long errorCount) throws Exception {
        return command(id,action,revision,request,errorCount,null);
    }
    public synchronized Map<String,Object> command(String id,String action,String revision,String request,long errorCount,String subscription) throws Exception {
        return command(id,action,revision,request,errorCount,subscription,null);
    }
    synchronized Map<String,Object> command(String id,String action,String revision,String request,long errorCount,String subscription,AccessControl.Principal actor) throws Exception {
        return command(id,action,revision,request,errorCount,subscription,actor,null);
    }
    synchronized Map<String,Object> command(String id,String action,String revision,String request,long errorCount,String subscription,AccessControl.Principal actor,ValidationRequest validation) throws Exception {
        return command(id,action,revision,request,errorCount,subscription,actor,validation,null);
    }
    synchronized Map<String,Object> command(String id,String action,String revision,String request,long errorCount,String subscription,AccessControl.Principal actor,ValidationRequest validation,RepairRequest repair) throws Exception {
        return command(id,action,revision,request,errorCount,subscription,actor,validation,repair,null);
    }
    synchronized Map<String,Object> command(String id,String action,String revision,String request,long errorCount,String subscription,AccessControl.Principal actor,ValidationRequest validation,RepairRequest repair,CommitRequest commit) throws Exception {
        return command(id,action,revision,request,errorCount,subscription,actor,validation,repair,commit,null);
    }
    synchronized Map<String,Object> command(String id,String action,String revision,String request,long errorCount,String subscription,AccessControl.Principal actor,ValidationRequest validation,RepairRequest repair,CommitRequest commit,SkipRequest skip) throws Exception {
        return command(id,action,revision,request,errorCount,subscription,actor,validation,repair,commit,skip,null);
    }
    synchronized Map<String,Object> command(String id,String action,String revision,String request,long errorCount,String subscription,AccessControl.Principal actor,ValidationRequest validation,RepairRequest repair,CommitRequest commit,SkipRequest skip,GapVerificationRequest gap) throws Exception {
        return command(id,action,revision,request,errorCount,subscription,actor,validation,repair,commit,skip,gap,null);
    }
    synchronized Map<String,Object> command(String id,String action,String revision,String request,long errorCount,String subscription,AccessControl.Principal actor,ValidationRequest validation,RepairRequest repair,CommitRequest commit,SkipRequest skip,GapVerificationRequest gap,CompensationRequest compensation) throws Exception {
        return command(id,action,revision,request,errorCount,subscription,actor,validation,repair,commit,skip,gap,compensation,null);
    }
    synchronized Map<String,Object> command(String id,String action,String revision,String request,long errorCount,String subscription,AccessControl.Principal actor,ValidationRequest validation,RepairRequest repair,CommitRequest commit,SkipRequest skip,GapVerificationRequest gap,CompensationRequest compensation,CorrectionRequest correction) throws Exception {
        return command(id,action,revision,request,errorCount,subscription,actor,validation,repair,commit,skip,gap,compensation,correction,null,null);
    }
    synchronized Map<String,Object> command(String id,String action,String revision,String request,long errorCount,String subscription,
                                            AccessControl.Principal actor,ValidationRequest validation,RepairRequest repair,CommitRequest commit,
                                            SkipRequest skip,GapVerificationRequest gap,CompensationRequest compensation,CorrectionRequest correction,
                                            String captureDigest,CaptureExclusionRequest captureExclusion) throws Exception {
        currentActor(actor);
        ensureOpen();requestId(request);
        boolean correcting="CORRECTION_EXECUTE".equals(action);
        if(correcting){
            if(!skipRecoveryEnabled())throw new Conflict("SKIP_DISABLED");
            if(actor==null||!actor.administers()||!actor.task(id))throw new SecurityException("FORBIDDEN");
            if(correction==null)throw new IllegalArgumentException("CORRECTION_APPROVAL_REQUIRED");
            correction=Model.JSON.readValue(Model.JSON.writeValueAsBytes(correction),CorrectionRequest.class);
            correction.validate(false,true);
        }else if(correction!=null)throw new IllegalArgumentException("CORRECTION_ACTION_REQUIRED");
        boolean compensating=CompensationRequest.handles(action);
        if (compensating) {
            if (!skipRecoveryEnabled()) throw new Conflict("SKIP_DISABLED");
            if (actor==null||!actor.administers()||!actor.task(id)) throw new SecurityException("FORBIDDEN");
            if (compensation==null) throw new IllegalArgumentException("COMPENSATION_APPROVAL_INVALID");
            compensation=Model.JSON.readValue(Model.JSON.writeValueAsBytes(compensation),CompensationRequest.class);
            compensation.validate(action);
        } else if (compensation!=null) throw new IllegalArgumentException("COMPENSATION_ACTION_REQUIRED");
        boolean gapping=Arrays.asList("GAP_VERIFY_PLAN","GAP_VERIFY_EXECUTE").contains(action);
        if(gapping||"GAP_VERIFY_CANCEL".equals(action)){if(!skipRecoveryEnabled())throw new Conflict("SKIP_DISABLED");if(actor==null||!actor.administers()||!actor.task(id))throw new SecurityException("FORBIDDEN");}
        if(gapping){if(gap==null)throw new IllegalArgumentException("GAP_VERIFICATION_REQUEST_INVALID");gap=Model.JSON.readValue(Model.JSON.writeValueAsBytes(gap),GapVerificationRequest.class);gap.validate("GAP_VERIFY_EXECUTE".equals(action));}else if(gap!=null)throw new IllegalArgumentException("GAP_VERIFICATION_ACTION_REQUIRED");
        boolean retaining="CAPTURE_RETAIN".equals(action);
        if(retaining){
            if(actor==null||!actor.administers()||!actor.task(id))throw new SecurityException("FORBIDDEN");
            if(errorCount<0||subscription!=null||captureDigest==null||!captureDigest.matches("[0-9a-f]{64}"))
                throw new IllegalArgumentException("CAPTURE_EVIDENCE_REQUEST_INVALID");
        }
        boolean mysqlDdl=TaskRequest.MYSQL_DDL_APPLY.equals(action);
        boolean postgresTruncate=TaskRequest.POSTGRES_TRUNCATE_APPROVE.equals(action);
        boolean oracleColumn=TaskRequest.ORACLE_COLUMN_APPLY.equals(action);
        if(mysqlDdl||postgresTruncate||oracleColumn){
            if(actor==null||!actor.administers()||!actor.task(id)||!nodeAllowed(actor))throw new SecurityException("FORBIDDEN");
            if(errorCount<0||subscription!=null)throw new IllegalArgumentException(
                    mysqlDdl?"MYSQL_DDL_REQUEST_INVALID":oracleColumn?"ORACLE_DDL_REQUEST_INVALID":"POSTGRESQL_TRUNCATE_REQUEST_INVALID");
            if(mysqlDdl)JdbcMysqlSchemaMigration.validateApproval(captureDigest,request);
            else if(oracleColumn)JdbcOracleColumnMigration.validateApproval(captureDigest,request);
            else PostgresTruncateRecovery.validateApproval(captureDigest,request);
        }
        boolean excluding="CAPTURE_EXCLUDE".equals(action);
        if(excluding){
            if(actor==null||!actor.administers()||!actor.task(id))throw new SecurityException("FORBIDDEN");
            if(errorCount<0||subscription!=null||captureExclusion==null)
                throw new IllegalArgumentException("CAPTURE_EXCLUSION_APPROVAL_REQUIRED");
            captureExclusion.validate();
        }else if(captureExclusion!=null)throw new IllegalArgumentException("CAPTURE_EXCLUSION_ACTION_REQUIRED");
        boolean reviewing="FAILURE_REVIEW".equals(action);
        boolean kafkaReview=TaskRequest.KAFKA_REVIEW_ACTION.equals(action);
        if(kafkaReview){
            if(actor==null||!actor.administers()||!actor.task(id))throw new SecurityException("FORBIDDEN");
            boolean routedByRatis = config.cluster != null && config.cluster.ratis != null
                    && config.cluster.ratis.commandKey != null && ownerRequests.contains(request);
            if(config.cluster==null||!config.cluster.sharedTasks&&!routedByRatis)throw new Conflict("GLOBAL_RECOVERY_RECEIPTS_REQUIRED");
            if(!failureReviewEnabled())throw new Conflict("FAILURE_REVIEW_DISABLED");
            TaskRequest.validateKafkaScope(revision,subscription,errorCount);
        }
        boolean confirming="CONFIRM_COMMIT".equals(action);
        boolean skipping=Arrays.asList("SKIP_TRANSACTION","SKIP_RETRY","SKIP_RECOVER","SKIP_CANCEL").contains(action);
        if(skipping){if(!skipRecoveryEnabled())throw new Conflict("SKIP_DISABLED");if(actor==null||!actor.administers()||!actor.task(id))throw new SecurityException("FORBIDDEN");if(skip==null)throw new IllegalArgumentException("SKIP_REQUEST_INVALID");skip=Model.JSON.readValue(Model.JSON.writeValueAsBytes(skip),SkipRequest.class);skip.validate(action);}
        else if(skip!=null)throw new IllegalArgumentException("SKIP_ACTION_REQUIRED");
        if(confirming){if(!commitRecoveryEnabled())throw new Conflict("FAILURE_ACK_DISABLED");if(actor==null||!actor.administers()||!actor.task(id))throw new SecurityException("FORBIDDEN");if(commit==null)throw new IllegalArgumentException("FAILURE_ACK_REQUEST_INVALID");commit=Model.JSON.readValue(Model.JSON.writeValueAsBytes(commit),CommitRequest.class);commit.validate();}
        else if(commit!=null)throw new IllegalArgumentException("FAILURE_ACK_ACTION_REQUIRED");
        if(reviewing){if(!failureReviewEnabled())throw new Conflict("FAILURE_REVIEW_DISABLED");if(actor==null||!actor.administers()||!actor.task(id))throw new SecurityException("FORBIDDEN");}
        boolean repairing=Arrays.asList("REPAIR_PLAN","REPAIR_EXECUTE").contains(action);
        if(repairing||"REPAIR_CANCEL".equals(action)){if(actor==null||!actor.administers()||!actor.task(id))throw new SecurityException("FORBIDDEN");}
        if(repairing){if(repair==null)throw new IllegalArgumentException("REPAIR_OPTIONS_REQUIRED");repair=Model.JSON.readValue(Model.JSON.writeValueAsBytes(repair),RepairRequest.class);repair.validate("REPAIR_EXECUTE".equals(action));}
        else if(repair!=null)throw new IllegalArgumentException("REPAIR_ACTION_REQUIRED");
        boolean validating=Arrays.asList("VALIDATE","VALIDATE_RETRY").contains(action);
        if(!TaskRequest.archivalAction(action)&&!correcting&&!compensating&&!kafkaReview&&!mysqlDdl&&!postgresTruncate&&!oracleColumn&&!Arrays.asList("START","STOP","PAUSE","RESUME","CHECK","RESUME_TARGET","VALIDATE","VALIDATE_RETRY","VALIDATE_CANCEL","REPAIR_PLAN","REPAIR_EXECUTE","REPAIR_CANCEL","FAILURE_REVIEW","CAPTURE_RETAIN","CAPTURE_EXCLUDE","CONFIRM_COMMIT","SKIP_TRANSACTION","SKIP_RETRY","SKIP_RECOVER","SKIP_CANCEL","GAP_VERIFY_PLAN","GAP_VERIFY_EXECUTE","GAP_VERIFY_CANCEL").contains(action))throw new IllegalArgumentException("ACTION_INVALID");
        if("VALIDATE_CANCEL".equals(action)&&(actor==null||!actor.administers()||!actor.task(id)))throw new SecurityException("FORBIDDEN");
        if(validating){if(actor==null||!actor.administers()||!actor.task(id))throw new SecurityException("FORBIDDEN");if(validation==null)throw new IllegalArgumentException("VALIDATION_OPTIONS_REQUIRED");validation=Model.JSON.readValue(Model.JSON.writeValueAsBytes(validation),ValidationRequest.class);validation.validate("VALIDATE_RETRY".equals(action));}
        else if(validation!=null)throw new IllegalArgumentException("VALIDATION_ACTION_REQUIRED");
        String signature=actionSignature(id,action,revision,errorCount,subscription,validation,repair,commit,skip,gap,compensation,correction,captureDigest,captureExclusion);
        if (replay(request, signature, actor) != null) {
            if (TaskRequest.DELETE_ARCHIVED_TASK.equals(action) && deleted(id)) return deletedTaskView(id);
            return view(id);
        }
        Entry e=require(id);
        if (e.ratisHandoff) throw new Conflict("TASK_BUSY");
        Control current=registry.tasks.get(id);
        if(!current.revision.equals(revision))throw new Conflict("REVISION_CHANGED");
        if (TaskRequest.archivalAction(action)) {
            return updateArchival(id, action, request, signature, actor, e, current);
        }
        if ("ARCHIVED".equals(current.desired)) throw new Conflict("TASK_ARCHIVED");
        if("GAP_VERIFY_CANCEL".equals(action)){
            Registry next=copy();Control state=next.tasks.get(id);Operation pending=state.operations.stream().filter(o->"PENDING".equals(o.status)&&o.gap!=null).findFirst().orElseThrow(()->new Conflict("GAP_VERIFICATION_NOT_RUNNING"));if(pending.cancelRequested)throw new Conflict("GAP_VERIFICATION_CANCEL_ALREADY_REQUESTED");pending.cancelRequested=true;state.revision=UUID.randomUUID().toString();
            Operation cancel=new Operation();cancel.id=request;cancel.action=action;cancel.status="SUCCEEDED";cancel.code="GAP_VERIFICATION_CANCEL_REQUESTED";cancel.finishedAt=Instant.now().toString();cancel.actorId=actor.id;cancel.actorRole=actor.role.name();cancel.result.put("subjectId",pending.gapPlanId);state.operations.add(cancel);receipt(next,request,id,signature,actor);persist(next);Thread thread=operationThreads.get(id);if(thread!=null)thread.interrupt();return view(id);
        }
        if("REPAIR_CANCEL".equals(action)){
            Registry next=copy();Control state=next.tasks.get(id);Operation pending=state.operations.stream().filter(o->"PENDING".equals(o.status)&&o.repair!=null).findFirst().orElseThrow(()->new Conflict("REPAIR_NOT_RUNNING"));if(pending.cancelRequested)throw new Conflict("REPAIR_CANCEL_ALREADY_REQUESTED");pending.cancelRequested=true;state.revision=UUID.randomUUID().toString();
            Operation cancel=new Operation();cancel.id=request;cancel.action=action;cancel.status="SUCCEEDED";cancel.code="REPAIR_CANCEL_REQUESTED";cancel.finishedAt=Instant.now().toString();cancel.actorId=actor.id;cancel.actorRole=actor.role.name();cancel.result.put("subjectId",pending.repair.planId);state.operations.add(cancel);receipt(next,request,id,signature,actor);persist(next);Thread thread=operationThreads.get(id);if(thread!=null)thread.interrupt();return view(id);
        }
        if("VALIDATE_CANCEL".equals(action)){
            Registry next=copy();Control state=next.tasks.get(id);Operation pending=state.operations.stream().filter(o->"PENDING".equals(o.status)&&o.validation!=null).findFirst().orElseThrow(()->new Conflict("VALIDATION_NOT_RUNNING"));if(pending.cancelRequested)throw new Conflict("VALIDATION_CANCEL_ALREADY_REQUESTED");pending.cancelRequested=true;state.revision=UUID.randomUUID().toString();
            Operation cancel=new Operation();cancel.id=request;cancel.action=action;cancel.status="SUCCEEDED";cancel.code="VALIDATION_CANCEL_REQUESTED";cancel.finishedAt=Instant.now().toString();cancel.actorId=actor.id;cancel.actorRole=actor.role.name();cancel.result.put("reportId",pending.validation.reportId);cancel.result.put("subjectId",pending.validation.reportId);state.operations.add(cancel);receipt(next,request,id,signature,actor);persist(next);Thread thread=operationThreads.get(id);if(thread!=null)thread.interrupt();return view(id);
        }
        if(current.operations.stream().anyMatch(o -> "PENDING".equals(o.status)))throw new Conflict("OPERATION_PENDING");
        if(validating){
            if(e.config.pipeline==null)throw new Conflict("VALIDATION_V3_REQUIRED");
            if("VALIDATE".equals(action)){
                Set<String> allowed=new HashSet<>();for(io.github.rivomesh.PipelineConfig.Target target:e.config.pipeline.targets)if(!target.product.messaging()&&!target.product.materialized())allowed.add(target.id);
                if(!allowed.containsAll(validation.targets))throw new Conflict("VALIDATION_TARGET_PROTOCOL_UNSUPPORTED");
                if(e.worker==null||!e.worker.alive()||!"RUNNING".equals(current.desired))throw new Conflict("VALIDATION_WORKER_REQUIRED");validation.reportId=UUID.randomUUID().toString();
            }
        }
        if(repairing){if(e.config.pipeline==null)throw new Conflict("REPAIR_V3_REQUIRED");if("REPAIR_EXECUTE".equals(action)&&!"PAUSED".equals(current.desired))throw new Conflict("REPAIR_REQUIRES_PAUSED");if("REPAIR_PLAN".equals(action))repair.planId=UUID.randomUUID().toString();}
        if((reviewing||confirming||skipping||gapping||compensating||correcting||Arrays.asList("RESUME","RESUME_TARGET").contains(action))&&errorCount<0)throw new IllegalArgumentException("ERROR_GENERATION_REQUIRED");
        if((reviewing||confirming||skipping||gapping||compensating||correcting||"RESUME_TARGET".equals(action))&&(e.config.pipeline==null||subscription==null||e.config.pipeline.targets.stream().noneMatch(t->t.id.equals(subscription))))throw new IllegalArgumentException("SUBSCRIPTION_REQUIRED");
        if(confirming&&!"PAUSED".equals(current.desired))throw new Conflict("FAILURE_ACK_REQUIRES_PIPELINE_PAUSED");
        if(skipping&&!"PAUSED".equals(current.desired))throw new Conflict("SKIP_REQUIRES_PIPELINE_PAUSED");
        if(correcting&&!"PAUSED".equals(current.desired))throw new Conflict("CORRECTION_REQUIRES_PIPELINE_PAUSED");
        if(compensating&&!"PAUSED".equals(current.desired))throw new Conflict("COMPENSATION_REQUIRES_PIPELINE_PAUSED");
        if(gapping&&!"PAUSED".equals(current.desired))throw new Conflict("SKIP_REQUIRES_PIPELINE_PAUSED");
        if(kafkaReview){
            if(e.config.pipeline==null||e.config.pipeline.targets.stream().noneMatch(t->t.id.equals(subscription)&&t.product==TargetProduct.KAFKA))
                throw new Conflict("KAFKA_RECOVERY_TARGET_UNSUPPORTED");
            if(!"PAUSED".equals(current.desired))throw new Conflict("KAFKA_RECOVERY_REQUIRES_PIPELINE_PAUSED");
        }
        Registry next=copy();Control state=next.tasks.get(id);state.revision=UUID.randomUUID().toString();
        Operation op=new Operation();op.id=request;op.action=action;op.errorCount=errorCount;op.subscriptionId=subscription;op.validation=validation;op.repair=repair;op.commit=commit;op.skip=skip;op.gap=gap;op.compensation=compensation;op.correction=correction;if(actor!=null){op.actorId=actor.id;op.actorRole=actor.role.name();}state.operations.add(op);
        if(retaining||excluding){
            if(e.config.pipeline==null||!"MYSQL".equals(e.config.pipeline.effectiveSourceType()))throw new Conflict("MYSQL_BINLOG_CONTENT_REVIEW_UNAVAILABLE");
            op.captureBoundaryHash=captureDigest;op.captureExclusion=captureExclusion;op.failureActorRevision=accounts().revision;
        }
        if(mysqlDdl){
            if(e.config.pipeline==null||!JdbcMysqlSchemaMigration.supported(e.config.pipeline))
                throw new Conflict("MYSQL_DDL_SHARED_POSTGRESQL_REQUIRED");
            op.mysqlDdlPlanHash=captureDigest;
            op.failureActorRevision=accounts().revision;
        }
        if(postgresTruncate){
            if(e.config.pipeline==null||!PostgresTruncateRecovery.supports(e.config.pipeline))
                throw new Conflict("POSTGRESQL_TRUNCATE_SHARED_POSTGRESQL_REQUIRED");
            op.postgresTruncatePlanHash=captureDigest;
            op.failureActorRevision=accounts().revision;
        }
        if(oracleColumn){
            if(e.config.pipeline==null||!JdbcOracleColumnMigration.supports(e.config.pipeline))
                throw new Conflict("ORACLE_DDL_SHARED_POSTGRESQL_REQUIRED");
            op.oracleColumnPlanHash=captureDigest;
            op.failureActorRevision=accounts().revision;
        }
        if(reviewing){op.failureEvidenceId=UUID.randomUUID().toString();op.failureActorRevision=accounts().revision;op.result.put("configurationRevision",revision);}
        if(kafkaReview)op.failureActorRevision=accounts().revision;
        if(correcting){op.failureEvidenceId=correction.evidenceId;op.failureActorRevision=accounts().revision;}
        if(compensating){op.failureEvidenceId=compensation.evidenceId;op.failureActorRevision=accounts().revision;}
        if(confirming){op.failureEvidenceId=commit.evidenceId;op.failureActorRevision=accounts().revision;}
        if(gapping){op.gapPlanId="GAP_VERIFY_PLAN".equals(action)?request:gap.planId;op.failureActorRevision=accounts().revision;}
        if(skipping){op.skipPlanId="SKIP_TRANSACTION".equals(action)?request:skip.planId;op.failureActorRevision=accounts().revision;if("SKIP_TRANSACTION".equals(action))op.failureEvidenceId=skip.evidenceId;}
        while(state.operations.size()>40)state.operations.remove(0);
        if("STOP".equals(action))state.desired="STOPPED";
        if("PAUSE".equals(action))state.desired="PAUSED";
        receipt(next,request,id,signature,actor);persist(next);
        if(Arrays.asList("START","RESUME","RESUME_TARGET").contains(action)){e.exits=0;e.retryAt=0;}
        return view(id);
    }
    private Map<String,Object> updateArchival(String id, String action, String request, String signature,
                                              AccessControl.Principal actor, Entry entry, Control current) throws Exception {
        if (actor == null || !actor.administers() || !actor.task(id) || !nodeAllowed(actor)) {
            throw new SecurityException("FORBIDDEN");
        }
        boolean archive = TaskRequest.ARCHIVE_TASK.equals(action);
        boolean delete = TaskRequest.DELETE_ARCHIVED_TASK.equals(action);
        if (archive && (!"STOPPED".equals(current.desired) || entry.worker != null)) {
            throw new Conflict("TASK_ARCHIVE_STOP_REQUIRED");
        }
        if (!archive && !"ARCHIVED".equals(current.desired)) throw new Conflict("TASK_NOT_ARCHIVED");
        if (current.operations.stream().anyMatch(op -> "PENDING".equals(op.status))) {
            throw new Conflict("OPERATION_PENDING");
        }

        Registry next = copy();
        Control state = next.tasks.get(id);
        String time = Instant.now().toString();
        state.revision = UUID.randomUUID().toString();
        if (archive) {
            state.desired = "ARCHIVED";
            state.archivedAt = time;
            state.archivedBy = actor.id;
        } else if (delete) {
            state.desired = "DELETED";
            state.deletedAt = time;
        } else {
            state.desired = "STOPPED";
            state.archivedAt = null;
            state.archivedBy = null;
        }

        Operation op = new Operation();
        op.id = request;
        op.action = action;
        op.status = "SUCCEEDED";
        op.code = switch (action) {
            case TaskRequest.ARCHIVE_TASK -> "TASK_ARCHIVED";
            case TaskRequest.DELETE_ARCHIVED_TASK -> "TASK_DELETED";
            default -> "TASK_ARCHIVE_RESTORED";
        };
        op.finishedAt = time;
        op.actorId = actor.id;
        op.actorRole = actor.role.name();
        state.operations.add(op);
        while (state.operations.size() > 40) state.operations.remove(0);
        receipt(next, request, id, signature, actor);
        persist(next);
        return delete ? deletedTaskView(id) : view(id);
    }

    private boolean deleted(String id) {
        Control state = registry.tasks.get(id);
        return state != null && "DELETED".equals(state.desired);
    }

    private Map<String,Object> deletedTaskView(String id) {
        Control state = registry.tasks.get(id);
        return Map.of("id", id, "revision", state.revision, "desired", state.desired, "deletedAt", state.deletedAt);
    }

    private void schedule() {
        List<Map.Entry<String,Entry>> tasks;
        synchronized(this){if(closed)return;try{flushAudit();}catch(AuditStore.Unavailable ignored){}tasks=entries.entrySet().stream().filter(task->!deleted(task.getKey())).toList();}
        for(Map.Entry<String,Entry> task:tasks)if(task.getValue().busy.compareAndSet(false,true)) {
            try {
                boolean validation; synchronized(this){validation=registry.tasks.get(task.getKey()).operations.stream().anyMatch(o->"PENDING".equals(o.status)&&Arrays.asList("VALIDATE","VALIDATE_RETRY","REPAIR_PLAN","REPAIR_EXECUTE","FAILURE_REVIEW","CAPTURE_RETAIN","CAPTURE_EXCLUDE",TaskRequest.MYSQL_DDL_APPLY,TaskRequest.POSTGRES_TRUNCATE_APPROVE,TaskRequest.ORACLE_COLUMN_APPLY,"CONFIRM_COMMIT","SKIP_TRANSACTION","SKIP_RETRY","SKIP_RECOVER","SKIP_CANCEL","GAP_VERIFY_PLAN","GAP_VERIFY_EXECUTE","COMPENSATION_PLAN","COMPENSATION_EXECUTE","CORRECTION_EXECUTE",ValidationArchive.COPY,ValidationArchive.RESTORE,ValidationArchive.RECLAIM,TaskRequest.KAFKA_REVIEW_ACTION).contains(o.action));}
                (validation?validations:controls).execute(() -> {
                try { reconcile(task.getKey(),task.getValue()); }
                catch(Exception e){task.getValue().problem=safeCode(e);}
                finally{task.getValue().busy.set(false);}
            }); } catch(RejectedExecutionException e){task.getValue().busy.set(false);}
        }
    }
    private void reconcile(String id,Entry entry) throws Exception {
        // Paused/status/CLI access must not repeatedly replace H2 AUTO_SERVER endpoints.
        synchronized(this){if(closed||deleted(id))return;}
        entry.config.holdExistingLocalJournal();
        if(entry.projectionPending)project(entry);
        Operation pending;String desired;
        synchronized(this){Control c=registry.tasks.get(id);desired=c.desired;pending=c.operations.stream().filter(o -> "PENDING".equals(o.status)).findFirst().orElse(null);}
        if(pending!=null) {
            String code="OK";Map<String,Object> result=new LinkedHashMap<>();Exception failure=null;
            KafkaRecoveryReview.Observation kafkaReview=null;
            boolean cancellableRecovery=TaskRequest.cancellableRecovery(pending.action);
            boolean recoveryCancelled=false;
            AtomicBoolean cancellation=new AtomicBoolean();
            try {
                if (!"STOP".equals(pending.action) && ratisTaskAdmission != null) {
                    if (!ownerWorkerLease.permitsStart()) return;
                    if (!"CHECK".equals(pending.action) && !confirmRatisTask(entry)) return;
                }
                if(cancellableRecovery){
                    synchronized(this){
                        if(closed)return;
                        recoveryCancelled=registry.tasks.get(id).operations.stream()
                                .anyMatch(op->pending.id.equals(op.id)&&op.cancelRequested);
                        if(recoveryCancelled&&System.currentTimeMillis()<entry.recoveryReceiptRetryAt)return;
                        recoveryCancellations.put(id,cancellation);
                    }
                }
                if(recoveryCancelled){
                    result="COMPENSATION_PLAN".equals(pending.action)?null:backend.recoveryReceipt(entry.config,
                            failureEvidenceDirectory(id),failureEvidenceScope(id),pending);
                    code=result==null?"RECOVERY_CANCELLED":String.valueOf(result.get("code"));
                }else switch(pending.action) {
                    case "CHECK":result=backend.check(entry.config);break;
                    case "CAPTURE_RETAIN":
                        if(entry.config.pipeline==null||pending.actorId==null||pending.captureBoundaryHash==null)
                            throw new Conflict("CAPTURE_EVIDENCE_REQUEST_INVALID");
                        result=CaptureRecoveryReview.retain(entry.config.pipeline,captureEvidenceDirectory(id),
                                pending.errorCount,pending.captureBoundaryHash,captureReceiptOwner(id),()->authorizeCapture(pending));
                        code="CAPTURE_EVIDENCE_RETAINED";break;
                    case TaskRequest.MYSQL_DDL_APPLY:
                        stop(entry);
                        result=JdbcMysqlSchemaMigration.applyNative(entry.config.pipeline,pending.errorCount,
                                pending.mysqlDdlPlanHash,pending.id,()->authorizeCapture(pending));
                        code="MYSQL_DDL_MIGRATION_APPLIED";break;
                    case TaskRequest.POSTGRES_TRUNCATE_APPROVE:
                        authorizeCapture(pending);
                        result=PostgresTruncateRecovery.approve(entry.config.pipeline,pending.errorCount,
                                pending.postgresTruncatePlanHash,pending.id,()->authorizeCapture(pending));
                        code="POSTGRESQL_TRUNCATE_APPROVED";break;
                    case TaskRequest.ORACLE_COLUMN_APPLY:
                        authorizeCapture(pending);
                        result=JdbcOracleColumnMigration.apply(entry.config.pipeline,pending.errorCount,
                                pending.oracleColumnPlanHash,pending.id,()->authorizeCapture(pending));
                        code="ORACLE_DDL_MIGRATION_APPLIED";break;
                    case "CAPTURE_EXCLUDE":
                        if(entry.config.pipeline==null||pending.actorId==null||pending.captureExclusion==null)
                            throw new Conflict("CAPTURE_EXCLUSION_APPROVAL_REQUIRED");
                        stop(entry);
                        CaptureExclusionRequest approval=pending.captureExclusion;
                        result=CaptureRecoveryReview.exclude(entry.config.pipeline,captureEvidenceDirectory(id),
                                pending.errorCount,approval.boundaryHash,approval.archiveSha256,approval.planHash,
                                pending.id,pending.actorId,approval.reason,()->authorizeCapture(pending));
                        code="CAPTURE_TRANSACTION_EXCLUDED";break;
                    case ValidationRetention.ACTION:
                        synchronized(this){
                            authorizeValidationMaintenance(pending);
                            ValidationRetention.review(reports(id),pending.validationRetention,pending.id,pending.actorId,
                                    config.validationRetentionMinimumDays);
                        }
                        code="VALIDATION_RETENTION_REVIEWED";break;
                    case ValidationArchive.COPY:case ValidationArchive.RESTORE:case ValidationArchive.RECLAIM:
                        ValidationArchive.Scope scope;
                        synchronized(this){
                            authorizeValidationMaintenance(pending);
                            scope=validationArchiveScope(id,pending.validationArchive.reportId(),!ValidationArchive.COPY.equals(pending.action));
                            if(ValidationArchive.RECLAIM.equals(pending.action))requireArchiveReclaim(id,pending.id);
                        }
                        ValidationArchive.Seal archived=ValidationArchive.execute(validationArchiveRoot(),reports(id),scope,pending.validationArchive,
                                pending.action,pending.id,pending.actorId,()->auditArchiveReclaim(id,pending));
                        result=Map.of("archiveId",archived.archiveId(),"hash",ValidationArchive.digest(archived));
                        code=switch(pending.action){
                            case ValidationArchive.COPY->"VALIDATION_ARCHIVE_SEALED";
                            case ValidationArchive.RESTORE->"VALIDATION_ARCHIVE_RESTORED";
                            default->"VALIDATION_ARCHIVE_RECLAIMED";
                        };
                        break;
                    case "VALIDATE":case "VALIDATE_RETRY":
                        synchronized(this){if(registry.tasks.get(id).operations.stream().anyMatch(o->o.id.equals(pending.id)&&o.cancelRequested))throw new Conflict("VALIDATION_CANCELLED");operationThreads.put(id,Thread.currentThread());}
                        if(pending.validation==null)throw new Conflict("VALIDATION_OPTIONS_REQUIRED");
                        if("VALIDATE".equals(pending.action)&&!Files.exists(reports(id).resolve(pending.validation.reportId))&&(entry.worker==null||!entry.worker.alive()))throw new Conflict("VALIDATION_WORKER_REQUIRED");
                        result=backend.validateRows(entry.config,reports(id),pending.validation,"VALIDATE_RETRY".equals(pending.action));code=String.valueOf(result.get("code"));break;
                    case "REPAIR_PLAN":case "REPAIR_EXECUTE":
                        synchronized(this){if(registry.tasks.get(id).operations.stream().anyMatch(o->o.id.equals(pending.id)&&o.cancelRequested))throw new Conflict("REPAIR_CANCELLED");operationThreads.put(id,Thread.currentThread());}
                        if(pending.repair==null||pending.actorId==null)throw new Conflict("REPAIR_OPTIONS_REQUIRED");
                        result=backend.repair(entry.config,reports(id),pending.repair,"REPAIR_EXECUTE".equals(pending.action),pending.actorId,pending.id,pending.createdAt);code=String.valueOf(result.get("code"));break;
                    case "GAP_VERIFY_PLAN":case "GAP_VERIFY_EXECUTE":
                        if(pending.gap==null||pending.actorId==null||pending.gapPlanId==null)throw new Conflict("GAP_VERIFICATION_REQUEST_INVALID");
                        synchronized(this){AccountDirectory.State access=accounts();AccountDirectory.User user=access.users.get(pending.actorId);if(!Objects.equals(pending.failureActorRevision,access.revision)||user==null||!user.enabled||user.deleted||user.role!=PlatformConfig.Role.ADMIN)throw new SecurityException("FORBIDDEN");if(!skipRecoveryEnabled())throw new Conflict("SKIP_DISABLED");if(registry.tasks.get(id).operations.stream().anyMatch(o->o.id.equals(pending.id)&&o.cancelRequested))throw new Conflict("GAP_VERIFICATION_CANCELLED_CHECK_RECEIPT");operationThreads.put(id,Thread.currentThread());}
                        result=backend.gapVerification(entry.config,reports(id),pending.gap,"GAP_VERIFY_EXECUTE".equals(pending.action),pending.id,pending.actorId,pending.createdAt,pending.subscriptionId,pending.errorCount);code=String.valueOf(result.get("code"));break;
                    case "SKIP_TRANSACTION":case "SKIP_RETRY":case "SKIP_RECOVER":case "SKIP_CANCEL":
                        if(pending.skip==null||pending.actorId==null||pending.skipPlanId==null)throw new Conflict("SKIP_REQUEST_INVALID");
                        synchronized(this){AccountDirectory.State access=accounts();AccountDirectory.User user=access.users.get(pending.actorId);if(!Objects.equals(pending.failureActorRevision,access.revision)||user==null||!user.enabled||user.deleted||user.role!=PlatformConfig.Role.ADMIN)throw new SecurityException("FORBIDDEN");if(!skipRecoveryEnabled())throw new Conflict("SKIP_DISABLED");}
                        result=backend.skip(entry.config,failureEvidenceDirectory(id),failureEvidenceScope(id),pending.action,pending.skip,pending.id,pending.actorId,pending.subscriptionId,pending.errorCount);code=String.valueOf(result.get("code"));break;
                    case "CORRECTION_EXECUTE":
                        if(pending.correction==null||pending.actorId==null)throw new Conflict("CORRECTION_APPROVAL_REQUIRED");
                        synchronized(this){
                            AccountDirectory.State access=accounts();
                            AccountDirectory.User user=access.users.get(pending.actorId);
                            if(!Objects.equals(pending.failureActorRevision,access.revision)||user==null||!user.enabled||user.deleted||user.role!=PlatformConfig.Role.ADMIN)
                                throw new SecurityException("FORBIDDEN");
                            if(!skipRecoveryEnabled())throw new Conflict("SKIP_DISABLED");
                        }
                        result=backend.correction(entry.config,failureEvidenceDirectory(id),failureEvidenceScope(id),
                                pending.correction,false,pending.id,pending.actorId,pending.subscriptionId,pending.errorCount,cancellation::get);
                        code=String.valueOf(result.get("code"));break;
                    case "COMPENSATION_PLAN":case "COMPENSATION_EXECUTE":
                        if (pending.compensation==null||pending.actorId==null) throw new Conflict("COMPENSATION_APPROVAL_INVALID");
                        synchronized(this){
                            AccountDirectory.State access=accounts();
                            AccountDirectory.User user=access.users.get(pending.actorId);
                            if (!Objects.equals(pending.failureActorRevision,access.revision)||user==null||!user.enabled||user.deleted||user.role!=PlatformConfig.Role.ADMIN)
                                throw new SecurityException("FORBIDDEN");
                            if (!skipRecoveryEnabled()) throw new Conflict("SKIP_DISABLED");
                        }
                        result=backend.compensate(entry.config,failureEvidenceDirectory(id),failureEvidenceScope(id),pending.action,pending.compensation,pending.id,pending.actorId,pending.subscriptionId,pending.errorCount,cancellation::get);
                        code=String.valueOf(result.get("code"));break;
                    case "CONFIRM_COMMIT":
                        if(pending.commit==null||pending.actorId==null)throw new Conflict("FAILURE_ACK_REQUEST_INVALID");
                        synchronized(this){AccountDirectory.State access=accounts();AccountDirectory.User user=access.users.get(pending.actorId);if(!Objects.equals(pending.failureActorRevision,access.revision)||user==null||!user.enabled||user.deleted||user.role!=PlatformConfig.Role.ADMIN)throw new SecurityException("FORBIDDEN");if(!commitRecoveryEnabled())throw new Conflict("FAILURE_ACK_DISABLED");}
                        result=backend.confirmCommit(entry.config,failureEvidenceDirectory(id),failureEvidenceScope(id),pending.commit,pending.id,pending.actorId,pending.subscriptionId,pending.errorCount);code="FAILURE_ACK_CONFIRMED";break;
                    case "FAILURE_REVIEW":
                        if(pending.failureEvidenceId==null||pending.actorId==null)throw new Conflict("FAILURE_REVIEW_OPTIONS_REQUIRED");
                        synchronized(this){AccountDirectory.State access=accounts();AccountDirectory.User user=access.users.get(pending.actorId);if(!Objects.equals(pending.failureActorRevision,access.revision)||user==null||!user.enabled||user.deleted||user.role!=PlatformConfig.Role.ADMIN)throw new SecurityException("FORBIDDEN");}
                        result=backend.reviewFailure(entry.config,failureEvidenceDirectory(id),failureEvidenceScope(id),pending.failureEvidenceId,pending.id,String.valueOf(pending.result.get("configurationRevision")),pending.actorId,pending.subscriptionId,pending.errorCount);code="FAILURE_EVIDENCE_READY";break;
                    case TaskRequest.KAFKA_REVIEW_ACTION:
                        synchronized(this){authorizeKafkaReview(id,pending);}
                        kafkaReview=backend.reviewKafkaReceipts(entry.config,pending.subscriptionId,pending.errorCount);
                        if(kafkaReview==null||!kafkaReview.matches(pending.subscriptionId,pending.errorCount))
                            throw new Conflict("KAFKA_RECOVERY_OBSERVATION_INVALID");
                        code=KafkaRecoveryReview.VERIFIED;break;
                    case "STOP":stop(entry);code="LOCAL_STOPPED";break;
                    case "PAUSE":
                        stop(entry);
                        if(backend.status(entry.config).isEmpty())code="LOCAL_PAUSED_NOT_INITIALIZED";
                        else {result=backend.pause(entry.config);code="SHARED_PAUSED";if(result.containsKey("targetFences")&&((Map<?,?>)result.get("targetFences")).values().stream().anyMatch(v->String.valueOf(v).startsWith("UNCONFIRMED")))code="PAUSE_PENDING_TARGET_FENCE";}break;
                    case "RESUME":backend.resume(entry.config,pending.errorCount);code="RESUME_REQUESTED";break;
                    case "RESUME_TARGET":backend.subscription(entry.config,pending.subscriptionId,pending.action,pending.errorCount);result.put("pipelineState",backend.status(entry.config).get("run_state"));code="TARGET_RESUME_REQUESTED";break;
                    case "START":
                        if(Arrays.asList("PAUSED","ERROR").contains(backend.status(entry.config).get("run_state")))throw new Conflict("TASK_PAUSED_USE_RESUME");
                        code="START_REQUESTED";break;
                    default:throw new Conflict("ACTION_INVALID");
                }
            }catch(Exception e){failure=e;code=safeCode(e);}
            finally{if(pending.validation!=null||pending.repair!=null||pending.gap!=null){operationThreads.remove(id,Thread.currentThread());Thread.interrupted();}}
            synchronized(this) {
                if(cancellableRecovery)recoveryCancellations.remove(id);
                if(TaskRequest.KAFKA_REVIEW_ACTION.equals(pending.action)){
                    if(closed)return;
                    if(failure==null)try{authorizeKafkaReview(id,pending);}
                    catch(Conflict changed){failure=changed;code=changed.getMessage();}
                }
                if(closed&&failure!=null&&(cancellableRecovery||Arrays.asList("CAPTURE_RETAIN","CAPTURE_EXCLUDE",TaskRequest.MYSQL_DDL_APPLY,TaskRequest.POSTGRES_TRUNCATE_APPROVE,TaskRequest.ORACLE_COLUMN_APPLY,
                        ValidationRetention.ACTION,ValidationArchive.COPY,ValidationArchive.RESTORE,ValidationArchive.RECLAIM).contains(pending.action)))return;
                Registry next=copy();
                Control state=next.tasks.get(id);
                Operation op=state.operations.stream().filter(o -> o.id.equals(pending.id)).findFirst().get();
                if(cancellableRecovery&&op.cancelRequested&&failure!=null){
                    if(recoveryCancelled)entry.recoveryReceiptRetryAt=System.currentTimeMillis()+5000;
                    if(!"RECOVERY_CANCEL_RESOLVING".equals(op.code)){
                        op.code="RECOVERY_CANCEL_RESOLVING";
                        persist(next);
                    }
                    return;
                }
                op.status=failure==null?"SUCCEEDED":"FAILED";op.correction=null;op.code=code;
                op.kafkaReview=failure==null?kafkaReview:null;
                op.result=result==null?new LinkedHashMap<>():result;op.finishedAt=Instant.now().toString();
                if(cancellableRecovery){
                    entry.recoveryReceiptRetryAt=0;
                    if(op.cancelRequested&&(result==null||"COMPENSATION_PLAN".equals(op.action))){
                        op.status="CANCELLED";
                        op.code="RECOVERY_CANCELLED";
                        op.result=new LinkedHashMap<>();
                    }
                }else if(op.cancelRequested){op.status="FAILED";op.code=op.gap!=null?"GAP_VERIFICATION_CANCELLED_CHECK_RECEIPT":op.repair==null?"VALIDATION_CANCELLED":"REPAIR_CANCELLED";}
                if(Arrays.asList("VALIDATE","VALIDATE_RETRY","REPAIR_EXECUTE").contains(op.action))state.desired="PAUSED";
                if(failure==null&&(TaskRequest.MYSQL_DDL_APPLY.equals(op.action)||TaskRequest.POSTGRES_TRUNCATE_APPROVE.equals(op.action)||TaskRequest.ORACLE_COLUMN_APPLY.equals(op.action)||"CAPTURE_EXCLUDE".equals(op.action)))state.desired="PAUSED";
                if(failure==null&&Arrays.asList("START","RESUME").contains(op.action))state.desired="RUNNING";
                if(failure==null&&"RESUME_TARGET".equals(op.action)&&"RUNNING".equals(result.get("pipelineState"))&&!"PAUSED".equals(state.desired))state.desired="RUNNING";
                persist(next);desired=state.desired;
            }
        }
        if(!"RUNNING".equals(desired)){stop(entry);entry.workerState="PAUSED".equals(desired)?"PAUSED":"STOPPED";}
        else if(!closed) {
            OwnerWorkerLease workerLease=managedWorkerLease(entry);
            synchronized(entry){if(entry.worker!=null&&!entry.worker.alive()) {
                boolean fenced=workerLease!=null&&workerLease.retired(entry.worker);
                entry.problem="WORKER_EXIT_"+entry.worker.exitCode();entry.workerDiagnostic=entry.worker.diagnostic();entry.worker=null;
                if(entry.permit){slots.release();entry.permit=false;}
                if(fenced){entry.retryAt=0;entry.exits=0;}
                else entry.retryAt=System.currentTimeMillis()+Math.min(60000,1000L<<Math.min(entry.exits++,6));
            }}
            if(entry.worker==null&&entry.exits<5&&System.currentTimeMillis()>=entry.retryAt
                    &&(workerLease==null||workerLease.permitsStart())) {
                if (ratisTaskAdmission != null) {
                    try {
                        if (!confirmRatisTask(entry) || !ratisWorkerStartAllowed.test(id)) {
                            entry.workerState = "QUEUED";
                            return;
                        }
                    } catch (ControlStore.Unavailable unavailable) {
                        entry.workerState = "QUEUED";
                        entry.problem = unavailable.getMessage();
                        return;
                    } catch (Conflict denied) {
                        entry.workerState = "QUEUED";
                        entry.problem = denied.getMessage();
                        entry.retryAt = System.currentTimeMillis() + 5000;
                        return;
                    }
                }
                try {synchronized(this){if(!closed&&!ownerStartBlocks.contains(id)&&!retiredOwners.contains(id)&&(registry.tasks.get(id).recipientImport==null||registry.tasks.get(id).recipientStart!=null)&&"RUNNING".equals(registry.tasks.get(id).desired))synchronized(entry){
                    if(slots.tryAcquire()){
                        entry.permit=true;
                        try{
                            Control committed=registry.tasks.get(id);
                            if(committed.configurationVersion!=null)versions.read(id,committed.configurationVersion,committed.configurationHash);
                            else PrivateFiles.write(entry.path,entry.config.workerYaml.getBytes(StandardCharsets.UTF_8));
                            if(entry.config.pipeline==null||!entry.config.pipeline.kafkaHistoryFromFirstSend)entry.config.holdLocalJournal();
                            Path log=logDirectory.resolve(id+".log");
                            entry.worker=workerLease==null?workers.start(entry.path,log,config.workerHeapMiB,kafkaGrant(entry))
                                    :workerLease.prepareAndLaunch(()->kafkaGrant(entry),
                                            grant->workers.start(entry.path,log,config.workerHeapMiB,grant));
                            if(entry.worker==null){slots.release();entry.permit=false;}
                            else entry.workerState="RUNNING";
                        }
                        catch(Exception e){slots.release();entry.permit=false;try{entry.config.closeLocalJournal();}catch(Exception close){e.addSuppressed(close);}throw e;}
                    }
                }}}
                catch(Exception e){entry.exits++;entry.retryAt=System.currentTimeMillis()+5000;entry.problem=safeCode(e);}
            }
            if (entry.worker == null && "RATIS_TASK_OWNER_MISMATCH".equals(entry.problem)) return;
            if(entry.worker==null){synchronized(this){entry.workerState=ownerStartBlocks.contains(id)?"OWNER_COMMAND_PENDING":entry.exits>=5?"CRASH_LOOP":System.currentTimeMillis()<entry.retryAt?"BACKOFF":"QUEUED";}}
        }
        try {
            Map<String,Object> database=publicStatus(backend.status(entry.config),entry.config);
            TaskWorker current=entry.worker;
            if(current!=null)entry.workerDiagnostic=current.diagnostic();
            TaskWorker.Diagnostic diagnostic=entry.workerDiagnostic;
            if(diagnostic!=null&&"RUNNING".equals(desired)&&!database.containsKey("error_stage")){
                database.put("worker_error_stage",diagnostic.phase.name());
                database.put("worker_error_code",diagnostic.code);
            }
            entry.database=database;entry.observedAt=Instant.now().toString();entry.statusAvailable=true;
            if(entry.database.isEmpty()&&!Arrays.asList("CRASH_LOOP","BACKOFF").contains(entry.workerState))entry.problem="NOT_INITIALIZED";
            else if(!Arrays.asList("CRASH_LOOP","BACKOFF").contains(entry.workerState))entry.problem=null;
        }catch(Exception e){
            entry.problem=safeCode(e);entry.statusAvailable=false;
            TaskWorker current=entry.worker;
            if(current!=null)entry.workerDiagnostic=current.diagnostic();
        }
    }
    private void stop(Entry e) throws Exception {
        synchronized(e){
            if(e.worker!=null){
                e.worker.stop();
                if(e.worker.alive())throw new Conflict("WORKER_STOP_UNCONFIRMED");
                OwnerWorkerLease workerLease=managedWorkerLease(e);
                if(workerLease!=null)workerLease.retired(e.worker);
                e.worker=null;
            }
            if(e.permit){slots.release();e.permit=false;}
            e.workerState="STOPPED";
        }
    }
    private static Map<String,Object> publicStatus(Map<String,Object> db,TaskDefinition config) {
        Map<String,Object> out=new LinkedHashMap<>();
        for(String key:Arrays.asList("phase","run_state","node_id","source_address","capture_gtid","capture_lsn","capture_scn","required_gtid","applied_sequence","covered_sequence","captured_sequence","updated_at","error_code","error_stage","error_sqlstate","error_vendor","error_table","error_sequence","error_gtid","error_count","pending_transactions","table_count","epoch","lastSequence","pendingBytes","snapshotBytes","identityBytes","maxBytes","completed_tables","sourcePosition","dataFormat","hasGaps","gapCount","gapCountLimited","openGapCount","verifiedGapCount","hasOpenGaps","hasSourceExclusions"))
            if(db.containsKey(key))out.put(key,db.get(key));
        Object captureLease=db.get("captureLeaseState");
        if(config.pipeline!=null&&Arrays.asList("CLAIMED","EXPIRED","UNCLAIMED").contains(captureLease))
            out.put("captureLeaseState",captureLease);
        if(config.pipeline!=null&&db.get("normalizedSequence") instanceof Number sequence)
            out.put("normalized_sequence",Long.toString(sequence.longValue()));
        if(config.pipeline!=null&&db.get("gapsBySubscription") instanceof Map){
            Map<?,?> observed=(Map<?,?>)db.get("gapsBySubscription");Map<String,Long> counts=new LinkedHashMap<>();
            for(io.github.rivomesh.PipelineConfig.Target target:config.pipeline.targets){Object count=observed.get(target.id);if(count instanceof Number&&((Number)count).longValue()>=0&&((Number)count).longValue()<=1001)counts.put(target.id,((Number)count).longValue());}
            out.put("gapsBySubscription",counts);
        }
        if(db.containsKey("tables")) {
            List<Map<String,Object>> rows=new ArrayList<>();
            for(Object item:(List<?>)db.get("tables")) {
                Map<?,?> row=(Map<?,?>)item;Map<String,Object> safe=new LinkedHashMap<>();
                for(String key:Arrays.asList("table","copiedRows","done"))safe.put(key,row.get(key));rows.add(safe);
            }out.put("tables",rows);
        }
        if(config.pipeline!=null&&db.get("snapshotAcknowledgments") instanceof Map<?,?> observed){
            Map<String,Long> counts=new LinkedHashMap<>();
            for(io.github.rivomesh.PipelineConfig.Target target:config.pipeline.targets){
                Object count=observed.get(target.id);
                if(count instanceof Long value&&value>=0)counts.put(target.id,value);
            }
            out.put("snapshotAcknowledgments",counts);
        }
        if(db.containsKey("subscriptions"))out.put("subscriptions",Model.JSON.valueToTree(db.get("subscriptions")));
        if(!db.isEmpty()&&!out.containsKey("sourcePosition")) {
            Map<String,String> payload=new LinkedHashMap<>();
            payload.put("capturedGtid",String.valueOf(db.get("capture_gtid")));payload.put("requiredGtid",String.valueOf(db.get("required_gtid")));
            out.put("sourcePosition",new SourcePosition(1,"MYSQL",config.source.clusterId,payload));
        }return out;
    }
    synchronized List<ControlStore.Task> nodeObservations(){
        List<ControlStore.Task> result=new ArrayList<>();
        for(Map.Entry<String,Entry> item:entries.entrySet()){
            if(deleted(item.getKey()))continue;
            Control control=registry.tasks.get(item.getKey());ControlStore.Task task=new ControlStore.Task();task.id=item.getKey();task.revision=control.revision;task.desired=control.desired;task.workerState=item.getValue().workerState;task.observedAt=item.getValue().observedAt;result.add(task);
        }return result;
    }
    public synchronized Map<String,Object> list() {return list(null);}
    synchronized Map<String,Object> list(AccessControl.Principal actor) {
        Map<String,Object> result=new LinkedHashMap<>();List<Map<String,Object>> tasks=new ArrayList<>();
        for(String id:entries.keySet())if(!deleted(id)&&nodeAllowed(actor)&&(actor==null||actor.task(id)))tasks.add(view(id));result.put("tasks",tasks);result.put("invalidConfigs",actor!=null&&(actor.scoped()||!nodeAllowed(actor))?Collections.emptyList():new ArrayList<>(invalid));return result;
    }
    public synchronized Map<String,Object> view(String id) {
        Entry e=require(id);Control c=registry.tasks.get(id);Map<String,Object> row=new LinkedHashMap<>();
        row.put("id",id);row.put("revision",c.revision);row.put("configurationVersion",c.configurationVersion);row.put("configurationProjectionPending",e.projectionPending);row.put("desired",c.desired);row.put("workerState",e.workerState);
        if(c.createdBy!=null){row.put("createdBy",c.createdBy);row.put("createdRole",c.createdRole);row.put("createdAt",c.createdAt);}
        if (c.archivedAt != null) {
            row.put("archivedAt", c.archivedAt);
            row.put("archivedBy", c.archivedBy);
        }
        row.put("sourceDatabase",e.config.databases());row.put("sourceCluster",e.config.source.clusterId);row.put("formatVersion",PipelineConfig.FORMAT_VERSION);
        row.put("targetSchema",e.config.target.schema);row.put("targetType",e.config.target.type);row.put("status",e.database);row.put("observedAt",e.observedAt);row.put("problem",e.problem);
        if(e.config.pipeline!=null){row.put("targetCount",e.config.pipeline.targets.size());row.put("destinations",e.config.destinations((String)e.database.get("generation")));}
        row.put("statusAvailable",e.statusAvailable);
        if(e.config.pipeline!=null)
            row.put("captureLeaseState",e.statusAvailable?e.database.getOrDefault("captureLeaseState","UNKNOWN"):"UNKNOWN");
        if (ratisTaskAdmission != null && e.config.pipeline.journal.splitStoreHandoff) {
            row.put("ratisHandoff", true);
        }
        row.put("sourceType",e.config.sourceType());
        // Copy operation views: serialization must never race a later request mutating controller state.
        com.fasterxml.jackson.databind.node.ArrayNode operations=Model.JSON.valueToTree(c.operations);
        for(com.fasterxml.jackson.databind.JsonNode operation:operations)
            ((com.fasterxml.jackson.databind.node.ObjectNode)operation).remove(List.of("correction","validationRetention","validationArchive","kafkaReview"));
        TaskWorker.Diagnostic startup=e.workerDiagnostic;
        if(startup!=null&&!e.statusAvailable&&"RUNNING".equals(c.desired)){
            row.put("workerErrorStage",startup.phase.name());
            row.put("workerErrorCode",startup.code);
        }
        row.put("operations",operations);return row;
    }
    private Entry require(String id){Entry e=entries.get(id);if(e==null||deleted(id))throw new NoSuchElementException("TASK_NOT_FOUND");return e;}
    Map<String,Object> handoffProbe(TaskRequest request,AccessControl.Principal actor)throws Exception{
        Map<String,Object> originalEvidence=null;
        SharedHandoffEvidence.ReceiptPlan closedReceipts=null;
        SharedHandoffEvidence.Failures failureArchive=null;
        CaptureArchiveReceipt.Owner rawCaptureOwner=null;
        synchronized(this){
            ensureOpen();currentActor(actor);
            if(!actor.administers()||!actor.task(request.taskId)||!nodeAllowed(actor))throw new SecurityException("FORBIDDEN");
            if(config.cluster==null||!config.cluster.sharedTasks)throw new Conflict("GLOBAL_HANDOFF_REQUIRED");
            if(request.kind==TaskRequest.Kind.HANDOFF_EVIDENCE_PROBE){
                Entry entry=require(request.taskId);Control task=registry.tasks.get(request.taskId);
                if(!"STOPPED".equals(task.desired)||!"STOPPED".equals(entry.workerState)
                        ||task.operations.stream().anyMatch(op->"PENDING".equals(op.status)))
                    throw new Conflict("HANDOFF_ORIGINAL_WORKER_CHANGED");
                Map<String,String> inventory=handoffOriginInventory(request.taskId);
                long receipts=registry.requests.values().stream().filter(receipt->request.taskId.equals(receipt.taskId)).count();
                originalEvidence=new LinkedHashMap<>(Map.of("state","REFUSED","code","ORIGINAL_PRIVATE_EVIDENCE_CUSTODY_UNPROVEN",
                        "originInventory",inventory,"retainedReceipts",receipts));
                if(config.cluster.handoffEvidenceRoot!=null){
                    verifyHandoffEvidenceScope(request,true);
                    closedReceipts=collectClosedHandoffReceipts(request.taskId,request.handoffClosedReceipts);
                    if(!"ABSENT".equals(inventory.get("failureEvidence")))
                        failureArchive=new SharedHandoffEvidence.Failures(failureEvidenceDirectory(request.taskId),
                                failureEvidenceScope(request.taskId));
                    if(!"ABSENT".equals(inventory.get("sourceEvidence")))rawCaptureOwner=captureReceiptOwner(request.taskId);
                }
            }else{
                if(entries.containsKey(request.taskId))throw new Conflict("CANDIDATE_TASK_ALREADY_PRESENT");
                if(request.kind==TaskRequest.Kind.HANDOFF_CUSTODY_PROBE)verifyHandoffEvidenceScope(request,false);
            }
        }
        Path archiveRoot=config.cluster.handoffEvidenceRoot==null?null:Path.of(config.cluster.handoffEvidenceRoot);
        if(originalEvidence!=null){
            if(closedReceipts!=null){
                if(closedReceipts.refusal()!=null)originalEvidence.put("closedReceipts",Map.of("state","REFUSED","code",closedReceipts.refusal()));
                try{
                    SharedHandoffEvidence.Archive archive=SharedHandoffEvidence.export(archiveRoot,request.handoffEvidenceScope,
                            reports(request.taskId),closedReceipts.receipts(),failureArchive);
                    if(archive.reports()>0)originalEvidence.put("shareableReports",Map.of("state","ARCHIVED","archive",archive));
                    if(archive.closedReceipts()>0)originalEvidence.put("closedReceipts",Map.of("state","ARCHIVED","archive",archive));
                    if(archive.failureRecords()>0)originalEvidence.put("historicalFailureEvidence",Map.of("state","ARCHIVED","archive",archive));
                    if(HandoffRecoveryInventory.receiptsOnly(archive)){
                        var complete=offlineHandoffInventory(request,actor,archive);
                        if(complete!=null&&complete.originInventory().equals(originalEvidence.get("originInventory")))
                            originalEvidence.put("offlineRecoveryInventory",complete);
                    }
                }catch(Exception failed){
                    originalEvidence.put("shareableReports",archiveRefusal(failed));
                    if(!closedReceipts.receipts().isEmpty())originalEvidence.put("closedReceipts",archiveRefusal(failed));
                    if(failureArchive!=null)originalEvidence.put("historicalFailureEvidence",archiveRefusal(failed));
                }
            }
            if(rawCaptureOwner!=null){
                try{
                    SharedHandoffEvidence.Archive archive=SharedHandoffEvidence.exportCapture(archiveRoot,
                            request.handoffEvidenceScope,captureEvidenceDirectory(request.taskId),rawCaptureOwner);
                    originalEvidence.put("rawCaptureEvidence",Map.of("state","ARCHIVED","archive",archive));
                }catch(Exception failed){originalEvidence.put("rawCaptureEvidence",archiveRefusal(failed));}
            }
            return originalEvidence;
        }
        if(request.kind==TaskRequest.Kind.HANDOFF_CUSTODY_PROBE){
            try{
                SharedHandoffEvidence.verify(archiveRoot,request.handoffEvidenceScope,request.handoffArchive);
                return Map.of("state","VERIFIED","archive",request.handoffArchive);
            }catch(Exception failed){return archiveRefusal(failed);}
        }
        if(request.kind!=TaskRequest.Kind.HANDOFF_CANDIDATE_PROBE||request.yaml==null||request.handoffCut==null)
            throw new IllegalArgumentException("HANDOFF_REQUEST_INVALID");
        try{
            TaskDefinition definition=parseTask(request.yaml,Paths.get(config.tasksDirectory),request.ownerNodeId);
            if(!request.taskId.equals(definition.jobId)||definition.pipeline==null)
                throw new Conflict("HANDOFF_CONFIGURATION_CHANGED");
            return Map.of("state","VERIFIED","cut",definition.pipeline.verifyHandoffCut(request.handoffCut));
        }catch(io.github.rivomesh.cdc.JdbcJournal.Busy active){
            return Map.of("state","REFUSED","code","HANDOFF_JOURNAL_LEASE_ACTIVE");
        }catch(Exception failure){
            String code=safeCode(failure);
            if(code==null||!code.matches("(HANDOFF|WRITER_ASSIGNMENT|JOURNAL|SOURCE|SINK)_[A-Z0-9_]{1,90}"))
                code="HANDOFF_CANDIDATE_ACCESS_UNVERIFIED";
            return Map.of("state","REFUSED","code",code);
        }
    }
    Map<String,Object> stageHandoffEvidence(TaskRequest request,AccessControl.Principal actor)throws Exception{
        HandoffStaging.Binding binding=request.handoffStaging;
        RawCaptureHandoffStaging.Binding raw=request.handoffRawStaging;
        ControlCipher guard;
        Path shared;
        synchronized(this){
            requireCandidateHandoffScope(request,actor);
            if(raw!=null&&(!binding.preparation().equals(raw.preparation())||!binding.evidence().equals(raw.evidence())
                    ||!binding.candidate().equals(raw.candidate())||!binding.scope().equals(raw.scope())))
                throw new Conflict("HANDOFF_RAW_STAGING_SCOPE_CHANGED");
            if(config.cluster.handoffEvidenceRoot==null)throw new Conflict("HANDOFF_ARCHIVE_DISABLED");
            shared=Path.of(config.cluster.handoffEvidenceRoot);
            guard=new ControlCipher(config.cluster.taskKey,config.cluster.id,registry.globalTaskIdentity);
        }
        Map<String,Object> staged=new LinkedHashMap<>(HandoffStaging.stage(statePath.getParent(),shared,binding,guard));
        RawCaptureHandoffStaging.Receipt rawReceipt=raw==null?null:RawCaptureHandoffStaging.stage(statePath.getParent(),shared,raw,guard);
        if(rawReceipt!=null)staged.put("rawCapture",rawReceipt);
        synchronized(this){
            ensureOpen();currentActor(actor);
            AuditStore.Event event=new AuditStore.Event();event.kind="MANAGED_HANDOFF_EVIDENCE_STAGED";
            event.taskId=request.taskId;event.subjectId=binding.preparation();event.actorId=actor.id;event.actorRole=actor.role.name();
            event.clientRequestHash=AuditStore.hash(request.requestId);event.operationHash=binding.archive().sha256();
            event.status="STAGED";appendAudit(event);
            if(rawReceipt!=null){
                AuditStore.Event capture=new AuditStore.Event();capture.kind="MANAGED_HANDOFF_RAW_CAPTURE_STAGED";
                capture.taskId=request.taskId;capture.subjectId=binding.preparation();capture.actorId=actor.id;
                capture.actorRole=actor.role.name();capture.clientRequestHash=event.clientRequestHash;
                capture.operationHash=rawReceipt.stagedSealSha256();capture.status="STAGED";appendAudit(capture);
            }
        }
        return staged;
    }
    Map<String,Object> prepareHandoffCandidate(TaskRequest request,AccessControl.Principal actor)throws Exception{
        HandoffPreparations.Plan plan=request.handoffPreparation;
        if(request.kind!=TaskRequest.Kind.HANDOFF_READINESS_RPC||plan==null||request.yaml==null)
            throw new IllegalArgumentException("HANDOFF_REQUEST_INVALID");
        ControlCipher guard;
        synchronized(this){
            requireCandidateHandoffScope(request,actor);
            if(!Objects.equals(plan.actor(),actor.id)||!Objects.equals(plan.actorRevision(),actor.authorizationRevision))
                throw new Conflict("AUTHORIZATION_CHANGED");
            guard=new ControlCipher(config.cluster.taskKey,config.cluster.id,registry.globalTaskIdentity);
        }
        HandoffCandidateAdmission.Ready ready=HandoffCandidateAdmission.prepare(statePath.getParent(),
                request.handoffStaging,plan,request.yaml,guard,successor->{
                    synchronized(this){
                        requireCandidateHandoffScope(request,actor);
                        TaskDefinition task=parseTask(successor);
                        if(!request.taskId.equals(task.jobId))throw new Conflict("HANDOFF_CANDIDATE_CONFIGURATION_CHANGED");
                        validateTask(task,null);
                        if(Files.exists(configurationFile(request.taskId+".yml"),LinkOption.NOFOLLOW_LINKS))
                            throw new Conflict("CONFIG_FILE_EXISTS");
                    }
                });
        synchronized(this){
            requireCandidateHandoffScope(request,actor);
            AuditStore.Event event=new AuditStore.Event();event.kind="MANAGED_HANDOFF_CANDIDATE_READY";
            event.taskId=request.taskId;event.subjectId=ready.preparation();event.actorId=actor.id;event.actorRole=actor.role.name();
            event.clientRequestHash=AuditStore.hash(request.requestId);event.operationHash=ready.configurationSha256();
            event.status=ready.desired();appendAudit(event);
        }
        return Model.JSON.convertValue(ready,Map.class);
    }
    io.github.rivomesh.cdc.JournalWriterAssignment.CutProof recheckPreparedHandoff(
            TaskRequest request,AccessControl.Principal actor,ManagedHandoff.CandidateAdmission admission)throws Exception{
        HandoffPreparations.Plan plan=request.handoffPreparation;
        ControlCipher guard;
        TaskDefinition original;
        synchronized(this){
            requireCandidateHandoffScope(request,actor);
            if(plan==null||!plan.actor().equals(actor.id)||!plan.actorRevision().equals(actor.authorizationRevision))
                throw new Conflict("AUTHORIZATION_CHANGED");
            guard=new ControlCipher(config.cluster.taskKey,config.cluster.id,registry.globalTaskIdentity);
            original=parseTask(request.yaml,Paths.get(config.tasksDirectory),plan.evidence().original().node());
            if(!request.taskId.equals(original.jobId)||original.pipeline==null)
                throw new Conflict("HANDOFF_CONFIGURATION_CHANGED");
        }
        var signed=new HandoffCandidateAdmission.Ready(admission.preparation(),admission.binding(),admission.desired(),
                admission.configurationSha256(),admission.stagingSha256(),admission.rawCapture());
        var staged=HandoffCandidateAdmission.verifyPrepared(statePath.getParent(),plan,guard,signed);
        synchronized(this){
            requireCandidateHandoffScope(request,actor);
            validateTask(parseTask(staged.successorYaml()),null);
            if(Files.exists(configurationFile(request.taskId+".yml"),LinkOption.NOFOLLOW_LINKS))
                throw new Conflict("CONFIG_FILE_EXISTS");
        }
        var cut=plan.evidence().cut();
        return original.pipeline.verifyHandoffCut(new io.github.rivomesh.cdc.JournalWriterAssignment.ExpectedCut(
                Long.parseLong(cut.epoch()),Long.parseLong(cut.sequence()),cut.checkpointSha256()));
    }

    private void requireCandidateHandoffScope(TaskRequest request,AccessControl.Principal actor){
        HandoffStaging.Binding binding=request.handoffStaging;
        ensureOpen();currentActor(actor);
        if(!actor.administers()||!actor.task(request.taskId)||!nodeAllowed(actor))throw new SecurityException("FORBIDDEN");
        if(config.cluster==null||!config.cluster.sharedTasks||!config.cluster.executes()||registry.globalTaskIdentity==null)
            throw new Conflict("GLOBAL_HANDOFF_REQUIRED");
        if(binding==null||!request.reference.equals(binding.preparation())||!request.identityHash.equals(binding.evidence())
                ||!request.taskId.equals(binding.scope().task())||!request.revision.equals(binding.scope().revision())
                ||!config.cluster.id.equals(binding.scope().cluster())||!nodeId().equals(binding.candidate().node())
                ||!Objects.equals(registry.ownerDirectoryIdentity,binding.candidate().directory()))
            throw new Conflict("HANDOFF_STAGING_SCOPE_CHANGED");
        if(entries.containsKey(request.taskId)||registry.tasks.containsKey(request.taskId)
                ||!Files.notExists(reports(request.taskId),LinkOption.NOFOLLOW_LINKS))
            throw new Conflict("CANDIDATE_TASK_ALREADY_PRESENT");
    }
    Map<String,Object> prepareOfflineHandoffCandidate(TaskRequest request,AccessControl.Principal actor)throws Exception{
        HandoffPreparations.Plan plan=request.handoffPreparation;
        ControlCipher guard;
        TaskDefinition original;
        SharedHandoffEvidence.Scope scope;
        synchronized(this){
            requireOfflineCandidate(request,actor);
            var evidence=plan.evidence();
            scope=new SharedHandoffEvidence.Scope(config.cluster.id,plan.task(),evidence.assessment(),evidence.revision(),
                    evidence.configuration(),evidence.original().directory(),evidence.candidate().directory());
            guard=new ControlCipher(config.cluster.taskKey,config.cluster.id,registry.globalTaskIdentity);
            original=parseTask(request.yaml,Paths.get(config.tasksDirectory),evidence.original().node());
            if(original.pipeline==null||!request.taskId.equals(original.jobId))
                throw new Conflict("HANDOFF_CANDIDATE_CONFIGURATION_CHANGED");
        }
        original.pipeline.verifyOriginalFreeze(plan.writerFreeze().cut(),plan.writerFreeze().fence());
        HandoffCandidateAdmission.Ready ready=HandoffCandidateAdmission.prepareFrozen(statePath.getParent(),scope,plan,
                request.yaml,guard,successor->{
                    synchronized(this){
                        requireOfflineCandidate(request,actor);
                        TaskDefinition task=parseTask(successor);
                        if(!request.taskId.equals(task.jobId))throw new Conflict("HANDOFF_CANDIDATE_CONFIGURATION_CHANGED");
                        validateTask(task,null);
                    }
                });
        synchronized(this){
            requireOfflineCandidate(request,actor);
            AuditStore.Event event=new AuditStore.Event();event.kind="MANAGED_HANDOFF_OFFLINE_CANDIDATE_READY";
            event.taskId=request.taskId;event.subjectId=plan.id();event.actorId=actor.id;event.actorRole=actor.role.name();
            event.clientRequestHash=AuditStore.hash(request.requestId);event.operationHash=ready.configurationSha256();
            event.status=ready.desired();appendAudit(event);
        }
        return Model.JSON.convertValue(ready,Map.class);
    }

    private void requireOfflineCandidate(TaskRequest request,AccessControl.Principal actor)throws Exception{
        ensureOpen();currentActor(actor);
        var plan=request.handoffPreparation;
        if(!request.offlineReadyRpc()||!Boolean.TRUE.equals(request.confirmOriginalUnavailable)
                ||plan==null||request.yaml==null||plan.writerFreeze()==null||plan.writerFreeze().offlineCommit()!=null
                ||!"ORIGINAL_FROZEN".equals(plan.phase())||!plan.id().equals(request.reference)||!plan.task().equals(request.taskId)
                ||!plan.evidence().revision().equals(request.revision)||!plan.evidence().proof().equals(request.identityHash)
                ||!plan.writerFreeze().manifestSha256().equals(request.handoffInventorySha256))
            throw new Conflict("HANDOFF_OFFLINE_COMMIT_FREEZE_REQUIRED");
        var evidence=plan.evidence();
        if(!actor.administers()||!actor.task(request.taskId)||!actor.node(evidence.original().node())
                ||!actor.node(evidence.candidate().node()))throw new SecurityException("FORBIDDEN");
        if(config.cluster==null||!config.cluster.sharedTasks||!config.cluster.executes()||registry.globalTaskIdentity==null
                ||!nodeId().equals(evidence.candidate().node())
                ||!evidence.candidate().directory().equals(registry.ownerDirectoryIdentity))
            throw new Conflict("HANDOFF_OFFLINE_CANDIDATE_CHANGED");
        if(entries.containsKey(request.taskId)||registry.tasks.containsKey(request.taskId)
                ||!Files.notExists(reports(request.taskId),LinkOption.NOFOLLOW_LINKS)
                ||!Files.notExists(configurationFile(request.taskId+".yml"),LinkOption.NOFOLLOW_LINKS))
            throw new Conflict("CANDIDATE_TASK_ALREADY_PRESENT");
    }

    Map<String,Object> verifyOriginalFreeze(TaskRequest request,AccessControl.Principal actor)throws Exception{
        boolean cancelling=request.kind==TaskRequest.Kind.HANDOFF_CANCEL_FREEZE_RPC;
        HandoffPreparations.Plan plan=request.handoffPreparation;
        if(!request.originalFreezeRpc()||plan==null||request.yaml==null||!request.reference.equals(plan.id())
                ||!request.taskId.equals(plan.task()))
            throw new IllegalArgumentException("HANDOFF_ORIGINAL_FREEZE_REQUEST_INVALID");
        HandoffRecoveryInventory.ReceiptOnly inventory=cancelling
                ?plan.writerFreeze()==null?null:plan.writerFreeze().inventory()
                :request.handoffStaging==null?null:request.handoffStaging.offlineInventory();
        if(inventory==null)throw new Conflict("HANDOFF_OFFLINE_INVENTORY_UNVERIFIED");
        TaskDefinition active;
        synchronized(this){
            active=parseTask(request.yaml);
            requireOriginalFreezeInventory(request,actor,plan,active,inventory);
        }
        io.github.rivomesh.cdc.JournalWriterAssignment.CutProof checked;
        if(cancelling){
            checked=plan.writerFreeze().cut();
            active.pipeline.verifyOriginalFreeze(checked,plan.writerFreeze().fence());
        }else{
            var cut=plan.evidence().cut();
            checked=active.pipeline.verifyHandoffCut(new io.github.rivomesh.cdc.JournalWriterAssignment.ExpectedCut(
                    Long.parseLong(cut.epoch()),Long.parseLong(cut.sequence()),cut.checkpointSha256()));
        }
        synchronized(this){
            requireOriginalFreezeInventory(request,actor,plan,active,inventory);
        }
        return Map.of("cut",checked,"receiptPayloadSha256",inventory.receiptPayloadSha256());
    }

    private void requireOriginalFreezeInventory(TaskRequest request,AccessControl.Principal actor,HandoffPreparations.Plan plan,
                                                TaskDefinition active,HandoffRecoveryInventory.ReceiptOnly inventory)throws Exception{
        ensureOpen();currentActor(actor);
        var evidence=plan.evidence();
        if(!actor.administers()||!actor.task(request.taskId)||!actor.node(evidence.original().node())
                ||!actor.node(evidence.candidate().node()))throw new SecurityException("FORBIDDEN");
        if(config.cluster==null||!config.cluster.sharedTasks||!config.cluster.executes()
                ||!evidence.original().node().equals(nodeId())
                ||!evidence.original().directory().equals(registry.ownerDirectoryIdentity)
                ||!request.revision.equals(evidence.revision())||!request.identityHash.equals(evidence.proof()))
            throw new Conflict("HANDOFF_ORIGINAL_FREEZE_CHANGED");
        var scope=new SharedHandoffEvidence.Scope(config.cluster.id,plan.task(),evidence.assessment(),evidence.revision(),
                evidence.configuration(),evidence.original().directory(),evidence.candidate().directory());
        inventory.requireScope(scope);
        Entry entry=require(request.taskId);
        Control task=registry.tasks.get(request.taskId);
        var yaml=new com.fasterxml.jackson.databind.ObjectMapper(new com.fasterxml.jackson.dataformat.yaml.YAMLFactory());
        if(active.pipeline==null||!quietOriginal(entry,task)||task.recipientImport!=null
                ||!yaml.readTree(entry.config.workerYaml).equals(yaml.readTree(active.workerYaml))
                ||!inventory.originInventory().equals(handoffOriginInventory(request.taskId)))
            throw new Conflict("HANDOFF_ORIGINAL_FREEZE_CHANGED");
        inventory.requireReceipts(collectClosedHandoffReceipts(request.taskId,request.handoffClosedReceipts));
    }

    private static boolean quietOriginal(Entry entry,Control task){
        return "STOPPED".equals(task.desired)&&"STOPPED".equals(entry.workerState)&&!entry.projectionPending
                &&(entry.worker==null||!entry.worker.alive())
                &&task.operations.stream().noneMatch(operation->"PENDING".equals(operation.status));
    }

    private synchronized HandoffRecoveryInventory.ReceiptOnly offlineHandoffInventory(
            TaskRequest request,AccessControl.Principal actor,SharedHandoffEvidence.Archive archive)throws Exception{
        ensureOpen();currentActor(actor);verifyHandoffEvidenceScope(request,true);
        Entry entry=require(request.taskId);
        Control task=registry.tasks.get(request.taskId);
        if(!quietOriginal(entry,task))return null;
        return HandoffRecoveryInventory.observe(request.handoffEvidenceScope,handoffOriginInventory(request.taskId),
                task.recipientImport!=null,collectClosedHandoffReceipts(request.taskId,request.handoffClosedReceipts),archive);
    }

    private Map<String,String> handoffOriginInventory(String task){
        return Map.of("validationReports",privateDirectoryState(reports(task)),
                "failureEvidence",privateDirectoryState(failureEvidenceDirectory(task)),
                "sourceEvidence",privateDirectoryState(captureEvidenceDirectory(task)));
    }

    private SharedHandoffEvidence.ReceiptPlan collectClosedHandoffReceipts(String task,SharedHandoffEvidence.ReceiptPlan plan){
        if(plan==null)return new SharedHandoffEvidence.ReceiptPlan(List.of(),"HANDOFF_CLOSED_RECEIPT_UNPROVEN");
        if(plan.refusal()!=null)return plan;
        Set<String> verified=new HashSet<>();
        for(SharedHandoffEvidence.ClosedReceipt expected:plan.receipts()){
            Receipt local=registry.requests.get(expected.request());
            OwnerReceipt actual=ownerOutcome(task,expected.request(),expected.kind());
            if(local==null||!task.equals(local.taskId)||!expected.signature().equals(local.signature)
                    ||!expected.actor().equals(local.actorId)||!expected.role().equals(local.actorRole)
                    ||!expected.phase().equals(actual.phase)||!expected.code().equals(actual.code)||!verified.add(expected.request()))
                return new SharedHandoffEvidence.ReceiptPlan(List.of(),"HANDOFF_CLOSED_RECEIPT_UNPROVEN");
        }
        long actual=registry.requests.entrySet().stream().filter(row->task.equals(row.getValue().taskId)).count();
        return actual==verified.size()?plan:new SharedHandoffEvidence.ReceiptPlan(List.of(),"HANDOFF_CLOSED_RECEIPT_UNPROVEN");
    }
    private void verifyHandoffEvidenceScope(TaskRequest request,boolean original){
        SharedHandoffEvidence.Scope scope=request.handoffEvidenceScope;
        if(scope==null||!config.cluster.id.equals(scope.cluster())||!request.taskId.equals(scope.task())
                ||!request.reference.equals(scope.assessment())||!request.revision.equals(scope.revision())
                ||!Objects.equals(registry.ownerDirectoryIdentity,original?scope.originalDirectory():scope.candidateDirectory()))
            throw new Conflict("HANDOFF_ARCHIVE_SCOPE_CHANGED");
    }
    private static Map<String,Object> archiveRefusal(Exception failure){
        String code=safeCode(failure);
        if(code==null||!code.matches("HANDOFF_[A-Z0-9_]{1,90}"))code="HANDOFF_ARCHIVE_UNAVAILABLE";
        return Map.of("state","REFUSED","code",code);
    }
    private static String privateDirectoryState(Path directory){
        for(Path path=directory;path!=null;path=path.getParent())if(Files.isSymbolicLink(path))return "UNSAFE";
        if(Files.isDirectory(directory,LinkOption.NOFOLLOW_LINKS))return "PRESENT";
        return Files.notExists(directory,LinkOption.NOFOLLOW_LINKS)?"ABSENT":"UNKNOWN";
    }
    synchronized Map<String,Object> workerDiagnostics(TaskRequest request,AccessControl.Principal actor)throws Exception{
        String id=request.taskId,subscription=request.subscriptionId;
        ensureOpen();
        currentActor(actor);
        if(!actor.administers())throw new SecurityException("FORBIDDEN");
        if(!actor.task(id)||!nodeAllowed(actor))throw new NoSuchElementException("TASK_NOT_FOUND");
        Entry entry=require(id);
        if(subscription!=null&&(entry.config.pipeline==null
                ||entry.config.pipeline.targets.stream().noneMatch(target->subscription.equals(target.id))))
            throw new Conflict("DIAGNOSTICS_TARGET_UNKNOWN");
        if(!diagnosticReads.take(System.nanoTime()))throw new Conflict("DIAGNOSTICS_RATE_LIMITED");
        Map<String,Object> result=WorkerDiagnostics.page(logDirectory.resolve(id+".log"),request.cursor,
                request.limit,subscription,request.diagnosticCategory,request.diagnosticSince);
        result.put("ownerNodeId",nodeId());
        return result;
    }

    Map<String,Object> reviewNativeDdl(TaskRequest request,AccessControl.Principal actor)throws Exception{
        boolean mysql=request.kind==TaskRequest.Kind.MYSQL_DDL_REVIEW;
        boolean oracle=request.kind==TaskRequest.Kind.ORACLE_COLUMN_REVIEW;
        TaskDefinition definition;
        synchronized(this){
            ensureOpen();currentActor(actor);
            if(!actor.administers())throw new SecurityException("FORBIDDEN");
            if(!actor.task(request.taskId)||!nodeAllowed(actor))throw new NoSuchElementException("TASK_NOT_FOUND");
            definition=require(request.taskId).config;
            requireDdlRevision(request);
        }
        if(definition.pipeline==null)throw new Conflict(mysql?"MYSQL_DDL_SHARED_POSTGRESQL_REQUIRED"
                :oracle?"ORACLE_DDL_SHARED_POSTGRESQL_REQUIRED":"POSTGRESQL_TRUNCATE_SHARED_POSTGRESQL_REQUIRED");
        Map<String,Object> reviewed;
        try{reviewed=mysql?JdbcMysqlSchemaMigration.reviewNative(definition.pipeline,request.errorCount)
                :oracle?JdbcOracleColumnMigration.review(definition.pipeline,request.errorCount)
                :PostgresTruncateRecovery.review(definition.pipeline,request.errorCount);}
        catch(IllegalStateException rejected){
            if(rejected.getMessage()!=null&&rejected.getMessage().matches("(?:MYSQL_DDL|ORACLE_DDL|POSTGRESQL_TRUNCATE)_[A-Z0-9_]+"))
                throw new Conflict(rejected.getMessage());
            throw rejected;
        }
        synchronized(this){
            ensureOpen();currentActor(actor);
            requireDdlRevision(request);
            if(definition!=require(request.taskId).config)throw new Conflict("REVISION_CHANGED");
        }
        return reviewed;
    }

    private void requireDdlRevision(TaskRequest request){
        if(!Objects.equals(registry.tasks.get(request.taskId).revision,request.revision))
            throw new Conflict("REVISION_CHANGED");
    }

    Map<String,Object> captureRecovery(String id,AccessControl.Principal actor)throws Exception{
        TaskDefinition definition;String revision;
        synchronized(this){
            ensureOpen();currentActor(actor);if(!actor.administers())throw new SecurityException("FORBIDDEN");
            if(!actor.task(id))throw new NoSuchElementException("TASK_NOT_FOUND");
            definition=require(id).config;revision=registry.tasks.get(id).revision;
        }
        if(definition.pipeline==null)throw new Conflict("SOURCE_REVIEW_V3_REQUIRED");
        Map<String,Object> result;
        try{result=CaptureRecoveryReview.inspect(definition.pipeline);}
        catch(IllegalStateException failure){
            String code=failure.getMessage();
            if("SOURCE_REVIEW_REQUIRES_CAPTURE_ERROR".equals(code)||"SOURCE_REVIEW_STALE".equals(code))throw new Conflict(code);
            throw failure;
        }
        synchronized(this){
            ensureOpen();currentActor(actor);
            if(definition!=require(id).config||!revision.equals(registry.tasks.get(id).revision))
                throw new Conflict("SOURCE_REVIEW_STALE");
        }
        return result;
    }
    Map<String,Object> captureExclusions(String id,String after,int limit,AccessControl.Principal actor)throws Exception{
        TaskDefinition definition;
        String revision;
        synchronized(this){
            ensureOpen();
            currentActor(actor);
            if(actor==null||!actor.administers())throw new SecurityException("FORBIDDEN");
            if(!actor.task(id)||!nodeAllowed(actor))throw new NoSuchElementException("TASK_NOT_FOUND");
            definition=require(id).config;
            revision=registry.tasks.get(id).revision;
        }
        if(definition.pipeline==null)throw new Conflict("SOURCE_REVIEW_V3_REQUIRED");
        Map<String,Object> page;
        try(io.github.rivomesh.cdc.JdbcJournal journal=new io.github.rivomesh.cdc.JdbcJournal(definition.pipeline.existingJournalSettings())){
            journal.verifyIdentity(definition.pipeline.fingerprint(),definition.pipeline.subscribers());
            page=journal.captureExclusions(after,limit);
        }
        synchronized(this){
            ensureOpen();
            currentActor(actor);
            if(!revision.equals(registry.tasks.get(id).revision))throw new Conflict("SOURCE_REVIEW_STALE");
        }
        return page;
    }
    private synchronized Void authorizeCapture(Operation pending) {
        ensureOpen();
        AccountDirectory.State directory=accounts();
        AccountDirectory.User user=directory.users.get(pending.actorId);
        if(!Objects.equals(directory.revision,pending.failureActorRevision)||user==null
                ||!user.enabled||user.deleted||user.role!=PlatformConfig.Role.ADMIN)
            throw new SecurityException("FORBIDDEN");
        return null;
    }
    private CaptureArchiveReceipt.Owner captureReceiptOwner(String id)throws Exception{
        if(config.cluster==null||!config.cluster.sharedTasks)return null;
        return new CaptureArchiveReceipt.Owner(id,config.cluster.nodeId,ownerDirectoryIdentity());
    }
    private Path captureEvidenceDirectory(String id){
        return Paths.get(config.dataDirectory).toAbsolutePath().normalize().resolve("capture-evidence").resolve(id);
    }
    private Path reports(String id){return Paths.get(config.dataDirectory).toAbsolutePath().normalize().resolve("validations").resolve(id);}
    private Path reportsForRead(String id,String report,AccessControl.Principal actor,HandoffEvidenceAdoption.Receipt authorized)throws Exception{
        Control task=registry.tasks.get(id);
        Path live=reports(id);
        if(authorized==null)return live;
        if(task.recipientImport==null)throw new Conflict("HANDOFF_ADOPTED_SCOPE_CHANGED");
        ControlCipher guard=new ControlCipher(config.cluster.taskKey,config.cluster.id,registry.globalTaskIdentity);
        boolean started=task.recipientStart!=null;
        if(!started&&!Files.notExists(live,LinkOption.NOFOLLOW_LINKS))throw new Conflict("HANDOFF_ADOPTED_PATH_OCCUPIED");
        Path adopted;
        try{
            adopted=HandoffEvidenceAdoption.reports(statePath.getParent(),id,nodeId(),registry.ownerDirectoryIdentity,
                    authorized.committedRevision(),task.recipientImport,guard,report,actor::node,authorized);
        }catch(NoSuchElementException missing){
            if(started&&(report==null||Files.isDirectory(live.resolve(report),LinkOption.NOFOLLOW_LINKS)))return live;
            throw missing;
        }
        if(adopted==null)throw new Conflict("HANDOFF_ADOPTED_CUSTODY_UNAVAILABLE");
        if(report!=null&&!Files.notExists(live.resolve(report),LinkOption.NOFOLLOW_LINKS))throw new Conflict("HANDOFF_ADOPTED_PATH_OCCUPIED");
        return adopted;
    }
    synchronized Map<String,Object> adoptedHandoffReceipt(String id,String request,AccessControl.Principal actor,
                                                        HandoffEvidenceAdoption.Receipt authorized)throws Exception{
        ensureOpen();currentActor(actor);
        if(!actor.administers()||!actor.task(id)||!nodeAllowed(actor))throw new SecurityException("FORBIDDEN");
        require(id);
        Control task=registry.tasks.get(id);
        if(authorized==null||task.recipientImport==null)throw new NoSuchElementException("RECOVERY_RECEIPT_NOT_FOUND");
        ControlCipher guard=new ControlCipher(config.cluster.taskKey,config.cluster.id,registry.globalTaskIdentity);
        var receipt=HandoffEvidenceAdoption.receipt(statePath.getParent(),id,nodeId(),registry.ownerDirectoryIdentity,
                authorized.committedRevision(),task.recipientImport,guard,request,actor::node,authorized);
        if(receipt==null)throw new NoSuchElementException("RECOVERY_RECEIPT_NOT_FOUND");
        return Map.of("id",receipt.request(),"status",receipt.phase(),"code",receipt.code(),"actorRole",receipt.role());
    }
    synchronized Map<String,Object> adoptedRawHistory(String id,AccessControl.Principal actor,
                                                      HandoffEvidenceAdoption.Receipt authorized)throws Exception{
        ensureOpen();currentActor(actor);
        if(!actor.administers()||!actor.task(id)||!nodeAllowed(actor))throw new SecurityException("FORBIDDEN");
        require(id);
        Control task=registry.tasks.get(id);
        if(authorized==null||task.recipientImport==null)throw new NoSuchElementException("HANDOFF_RAW_HISTORY_NOT_FOUND");
        ControlCipher guard=new ControlCipher(config.cluster.taskKey,config.cluster.id,registry.globalTaskIdentity);
        return HandoffEvidenceAdoption.rawHistory(statePath.getParent(),id,nodeId(),registry.ownerDirectoryIdentity,
                authorized.committedRevision(),task.recipientImport,guard,actor::node,authorized);
    }
    synchronized Map<String,Object> adoptedFailureHistory(String id,AccessControl.Principal actor,
                                                          HandoffEvidenceAdoption.Receipt authorized)throws Exception{
        ensureOpen();currentActor(actor);
        if(!actor.administers()||!actor.task(id)||!nodeAllowed(actor))throw new SecurityException("FORBIDDEN");
        require(id);
        Control task=registry.tasks.get(id);
        if(authorized==null||task.recipientImport==null)throw new NoSuchElementException("HANDOFF_FAILURE_HISTORY_NOT_FOUND");
        ControlCipher guard=new ControlCipher(config.cluster.taskKey,config.cluster.id,registry.globalTaskIdentity);
        return HandoffEvidenceAdoption.failureHistory(statePath.getParent(),id,nodeId(),registry.ownerDirectoryIdentity,
                authorized.committedRevision(),task.recipientImport,guard,actor::node,authorized);
    }
    private Path failureEvidenceDirectory(String id){return Paths.get(config.dataDirectory).toAbsolutePath().normalize().resolve("failure-evidence").resolve(id);}
    private io.github.rivomesh.recovery.FailureEvidence.Scope failureEvidenceScope(String id)throws Exception{
        io.github.rivomesh.recovery.FailureEvidence.Scope scope=new io.github.rivomesh.recovery.FailureEvidence.Scope();scope.taskId=id;scope.ownerNodeId=nodeId()==null?"local":nodeId();scope.ownerDirectoryId=ownerDirectoryIdentity();return scope;
    }
    synchronized Map<String,Object> failureEvidence(String id,String evidence,String view,int from,int limit,AccessControl.Principal actor)throws Exception{
        currentActor(actor);if(actor==null||!actor.administers())throw new SecurityException("FORBIDDEN");if(!actor.task(id)||!nodeAllowed(actor))throw new NoSuchElementException("TASK_NOT_FOUND");require(id);
        if(!failureReviewEnabled())throw new Conflict("FAILURE_REVIEW_DISABLED");io.github.rivomesh.recovery.FailureEvidence.uuid(evidence);
        if(view!=null&&!Arrays.asList("RAW","NORMALIZED").contains(view))throw new IllegalArgumentException("FAILURE_EVIDENCE_PAGE_INVALID");
        Map<String,Object> result=backend.failureEvidence(failureEvidenceDirectory(id),failureEvidenceScope(id),evidence,view,from,limit);
        AuditStore.Event event=new AuditStore.Event();event.kind=view==null?"FAILURE_EVIDENCE_SUMMARY_READ":"FAILURE_EVIDENCE_EVENTS_READ";event.action=view==null?"READ_FAILURE_SUMMARY":"READ_FAILURE_EVENTS";event.taskId=id;event.subjectId=evidence;event.operationHash=String.valueOf(result.get("hash"));event.actorId=actor.id;event.actorRole=actor.role.name();event.status="RESPONSE_PREPARED";appendAudit(event);return result;
    }
    Map<String,Object> reviewDestinationReceipt(TaskRequest request,AccessControl.Principal actor)throws Exception{
        TaskDefinition definition;
        synchronized(this){
            definition=destinationReceiptTask(request,actor).config;
        }
        Map<String,Object> result;
        try{
            result=backend.reviewDestinationReceipt(definition,request.subscriptionId,request.errorCount);
        }catch(io.github.rivomesh.SyncFailure refused){
            if(refused.code!=null&&refused.code.matches("(?:ARTEMIS|CLASSIC|ROCKETMQ|PULSAR)_[A-Z_]{3,100}"))throw new Conflict(refused.code);
            throw refused;
        }catch(IllegalStateException|IllegalArgumentException invalid){
            String code=invalid.getMessage();
            if(code!=null&&code.matches("(?:CLICKHOUSE|DORIS|HIVE|ARTEMIS|CLASSIC|ROCKETMQ|REDIS_STREAMS|NATS_JETSTREAM|PULSAR|RABBIT|DESTINATION_RECEIPT)_[A-Z_]{3,100}"))
                throw new Conflict(code);
            throw invalid;
        }
        synchronized(this){
            if(destinationReceiptTask(request,actor).config!=definition)throw new Conflict("REVISION_CHANGED");
            AuditStore.Event audit=new AuditStore.Event();
            audit.kind="DESTINATION_RECEIPT_READ";audit.action="READ_DESTINATION_RECEIPT";audit.taskId=request.taskId;
            audit.subjectId=request.subscriptionId;audit.actorId=actor.id;audit.actorRole=actor.role.name();
            audit.operationHash=(String)result.get("nativeReceiptSha256");audit.status="RESPONSE_PREPARED";
            appendAudit(audit);
        }
        return result;
    }

    private Entry destinationReceiptTask(TaskRequest request,AccessControl.Principal actor){
        ensureOpen();currentActor(actor);
        if(actor==null||!actor.administers()||!actor.task(request.taskId)||!nodeAllowed(actor))throw new SecurityException("FORBIDDEN");
        if(!failureReviewEnabled())throw new Conflict("FAILURE_REVIEW_DISABLED");
        Entry entry=require(request.taskId);
        Control control=registry.tasks.get(request.taskId);
        if(!request.revision.equals(control.revision))throw new Conflict("REVISION_CHANGED");
        if(!"PAUSED".equals(control.desired))throw new Conflict("DESTINATION_RECEIPT_REQUIRES_PIPELINE_PAUSED");
        if(entry.config.pipeline==null||entry.config.pipeline.targets.stream().noneMatch(
                target->request.subscriptionId.equals(target.id)&&io.github.rivomesh.cdc.DestinationReceiptReview.supports(target)))
            throw new Conflict("DESTINATION_RECEIPT_TARGET_UNSUPPORTED");
        return entry;
    }

    Map<String,Object> planKafkaNotice(TaskRequest request,AccessControl.Principal actor)throws Exception{
        DurableCommands.KafkaNoticePredecessor predecessor=request.kafkaNoticePredecessor;
        TaskDefinition definition;
        String localRevision;
        KafkaNoticePlanning.TopicReservation reservation;
        PipelineConfig.Target target;
        synchronized(this){
            definition=kafkaNoticeTask(request,actor).config;
            localRevision=registry.tasks.get(request.taskId).revision;
            String targetId=predecessor.receipt().observation().target();
            target=definition.pipeline.targets.stream().filter(item->item.id.equals(targetId)
                            &&item.product==TargetProduct.KAFKA).findFirst()
                    .orElseThrow(()->new Conflict("KAFKA_NOTICE_TARGET_UNSUPPORTED"));
            PipelineConfig.KafkaNotice notice=target.messaging.recoveryNotice;
            if(notice==null)throw new Conflict("KAFKA_NOTICE_CONTROL_TOPIC_REQUIRED");
            reservation=new KafkaNoticePlanning.TopicReservation(notice.reservationId,request.taskId,targetId,
                    notice.controlTopic,notice.clusterSha256,notice.topicId);
        }
        KafkaNoticePlanning.Prepared plan;
        try{
            if(request.kafkaSkipReason==null)
                plan=backend.planKafkaNotice(definition,predecessor.task(),predecessor.administrator(),predecessor.receipt(),reservation);
            else
                plan=KafkaNoticePlanning.inspect(definition.pipeline,predecessor.task(),predecessor.administrator(),
                        predecessor.receipt(),reservation,request.kafkaSkipReason);
        }
        catch(IllegalArgumentException|IllegalStateException failed){
            String code=failed.getMessage();
            if(code!=null&&code.matches("(?:KAFKA_NOTICE|KAFKA_RECOVERY)_[A-Z0-9_]{1,90}"))
                throw new Conflict(code);
            throw failed;
        }
        if(plan==null||!predecessor.task().equals(plan.task())||!predecessor.administrator().equals(plan.administrator())
                ||!request.reference.equals(plan.predecessorRequestId())||!reservation.equals(plan.controlTopic()))
            throw new Conflict("KAFKA_NOTICE_PLAN_CHANGED");
        PlatformConfig.KafkaNoticeWriter identity=config.kafkaNoticeWriters.stream()
                .filter(item->request.taskId.equals(item.taskId)&&target.id.equals(item.targetId)).findFirst().orElse(null);
        KafkaNoticeWriterReview.Result writerEntitlement=identity==null?KafkaNoticeWriterReview.Result.notConfigured():
                KafkaNoticeWriterReview.inspect(target,plan,identity.clusterSha256,identity.topicId,identity.bootstrapServers,
                        identity.username,identity.password);
        synchronized(this){
            if(kafkaNoticeTask(request,actor).config!=definition||!localRevision.equals(registry.tasks.get(request.taskId).revision))
                throw new Conflict("REVISION_CHANGED");
            AuditStore.Event event=new AuditStore.Event();
            event.kind="KAFKA_NOTICE_PLAN_READ";event.action="READ_KAFKA_NOTICE_PLAN";event.taskId=request.taskId;
            event.subjectId=request.reference;event.actorId=actor.id;event.actorRole=actor.role.name();
            event.operationHash=plan.approvalSha256();event.status="RESPONSE_PREPARED";appendAudit(event);
            return Map.of("status","KAFKA_NOTICE_PLAN_REVIEWED","plan",plan,"approvalSha256",plan.approvalSha256(),
                    "executionAuthorized",false,"publicationBlockCode","KAFKA_NOTICE_GLOBAL_OWNERSHIP_UNVERIFIED",
                    "writerEntitlement",writerEntitlement);
        }
    }

    KafkaNoticePlanning.DispatchReceipt dispatchKafkaNotice(DurableCommands.KafkaNoticePreflight retained,
                                                            AccessControl.Principal actor,KafkaNoticePlanning.DispatchFence fence)throws Exception{
        var approved=retained.approval();
        var plan=approved.plan();
        TaskRequest request=TaskRequest.of(TaskRequest.Kind.KAFKA_NOTICE_PLAN,plan.task().taskId());
        request.revision=plan.task().revision();request.reference=plan.predecessorRequestId();
        request.kafkaNoticePredecessor=retained.predecessor();
        request.kafkaSkipReason=plan.skipReason();
        PlatformConfig.KafkaNoticeWriter writer=config.kafkaNoticeWriters.stream()
                .filter(item->request.taskId.equals(item.taskId)&&plan.failure().targetId().equals(item.targetId))
                .findFirst().orElseThrow(()->new Conflict("KAFKA_NOTICE_WRITER_NOT_CONFIGURED"));
        PipelineConfig pipeline;
        synchronized(this){
            Entry entry=kafkaNoticeTask(request,actor);
            pipeline=parseTask(entry.config.workerYaml,entry.path.getParent()).pipeline;
        }
        var completed=KafkaNoticePlanning.completedTerminal(pipeline,plan,fence);
        if(completed!=null)return completed;
        var current=planKafkaNotice(request,actor);
        if(!plan.equals(current.get("plan"))||!approved.writer().equals(current.get("writerEntitlement")))
            throw new Conflict("KAFKA_NOTICE_APPROVAL_CHANGED");
        return KafkaNoticePlanning.dispatch(pipeline,plan,writer.bootstrapServers,writer.username,writer.password,fence);
    }

    Map<String,Object> probeKafkaCatalog(KafkaNoticeCatalog.Selection selection,AccessControl.Principal actor)throws Exception{
        synchronized(this){
            ensureOpen();currentActor(actor);
            if(actor==null||!actor.administers()||!actor.task(selection.task())||!nodeAllowed(actor))throw new SecurityException("FORBIDDEN");
            if(config.cluster==null||!config.cluster.sharedTasks||!config.cluster.executes()||!failureReviewEnabled())
                throw new Conflict("OWNER_QUERY_UNAVAILABLE");
            if(!Objects.equals(selection.owner(),nodeId())||!Objects.equals(selection.directory(),registry.ownerDirectoryIdentity))
                throw new Conflict("KAFKA_NOTICE_CATALOG_CHANGED");
        }
        return KafkaNoticeCatalog.observe(selection,yaml->{
            TaskDefinition definition=parseTask(yaml);
            if(!selection.task().equals(definition.jobId)||definition.pipeline==null)
                throw new Conflict("KAFKA_NOTICE_CATALOG_CHANGED");
            return definition.pipeline;
        });
    }

    Map<String,Object> reviewKafkaPhysicalReceipt(TaskRequest request,AccessControl.Principal actor,String authority,
                                                  ControlCipher cipher)throws Exception{
        var predecessor=request.kafkaNoticePredecessor;
        TaskDefinition definition;
        TaskDefinition current;
        String localRevision;
        synchronized(this){
            Entry entry=kafkaNoticeTask(request,actor);
            definition=entry.config;
            localRevision=registry.tasks.get(request.taskId).revision;
            current=parseTask(definition.workerYaml,entry.path.getParent());
        }
        var scope=new KafkaPhysicalReceipt.Scope(authority,request.taskId,predecessor.task().ownerDirectoryId(),
                predecessor.task().configurationVersion(),io.github.rivomesh.cdc.Codec.sha256(definition.workerYaml.getBytes(StandardCharsets.UTF_8)));
        Map<String,Object> result;
        try{
            result=backend.reviewKafkaPhysicalReceipt(current,scope,predecessor.receipt(),cipher.signature(scope.keyDomain()),
                    witness->cipher.matches(witness.member().signatureDomain(),witness.signature()));
        }catch(IllegalStateException rejected){
            String code=rejected.getMessage();
            if(code!=null&&code.matches("KAFKA_PHYSICAL_RECEIPT_[A-Z_]{1,70}"))throw new Conflict(code);
            throw rejected;
        }
        synchronized(this){
            if(kafkaNoticeTask(request,actor).config!=definition||!localRevision.equals(registry.tasks.get(request.taskId).revision))
                throw new Conflict("REVISION_CHANGED");
            AuditStore.Event event=new AuditStore.Event();
            event.kind="KAFKA_PHYSICAL_RECEIPT_READ";event.action="READ_KAFKA_PHYSICAL_RECEIPT";event.taskId=request.taskId;
            event.subjectId=request.reference;event.actorId=actor.id;event.actorRole=actor.role.name();
            event.operationHash=(String)result.get("receiptSha256");event.status="RESPONSE_PREPARED";appendAudit(event);
        }
        return result;
    }

    synchronized TaskDefinition kafkaNoticeConfiguration(TaskRequest request, AccessControl.Principal actor) throws IOException {
        return kafkaNoticeTask(request, actor).config;
    }

    private Entry kafkaNoticeTask(TaskRequest request,AccessControl.Principal actor)throws IOException{
        ensureOpen();currentActor(actor);
        if(actor==null||!actor.administers()||!actor.task(request.taskId)||!nodeAllowed(actor))throw new SecurityException("FORBIDDEN");
        boolean ratisPreview=(request.kind==TaskRequest.Kind.KAFKA_NOTICE_PLAN
                ||request.kind==TaskRequest.Kind.KAFKA_PHYSICAL_RECEIPT)&&config.cluster!=null
                &&config.cluster.ratis!=null&&config.cluster.ratis.commandKey!=null;
        if(config.cluster==null||!config.cluster.sharedTasks&&!ratisPreview)throw new Conflict("GLOBAL_RECOVERY_RECEIPTS_REQUIRED");
        if(!failureReviewEnabled())throw new Conflict("FAILURE_REVIEW_DISABLED");
        DurableCommands.KafkaNoticePredecessor predecessor=request.kafkaNoticePredecessor;
        if(predecessor==null||!Objects.equals(nodeId(),predecessor.task().ownerNodeId())
                ||!Objects.equals(ownerDirectoryIdentity(),predecessor.task().ownerDirectoryId()))
            throw new Conflict("KAFKA_NOTICE_PREDECESSOR_SCOPE_CHANGED");
        if(!actor.id.equals(predecessor.administrator().actorId())
                ||!Objects.equals(actor.authorizationRevision,predecessor.administrator().authorizationRevision()))
            throw new SecurityException("FORBIDDEN");
        Entry entry=require(request.taskId);Control control=registry.tasks.get(request.taskId);
        if(ratisPreview){
            if(!request.revision.equals(control.revision))throw new Conflict("REVISION_CHANGED");
            if(!predecessor.task().configurationVersion().equals(control.configurationVersion))
                throw new Conflict("KAFKA_NOTICE_PREDECESSOR_SCOPE_CHANGED");
        }
        if(entry.config.pipeline==null)throw new Conflict("KAFKA_NOTICE_TARGET_UNSUPPORTED");
        if(!"PAUSED".equals(control.desired))throw new Conflict("KAFKA_NOTICE_REQUIRES_PIPELINE_PAUSED");
        if(control.operations.stream().anyMatch(op->"PENDING".equals(op.status)))throw new Conflict("OPERATION_PENDING");
        return entry;
    }

    private Entry recoveryRead(String id,AccessControl.Principal actor)throws Exception{
        ensureOpen();currentActor(actor);if(actor==null||!actor.administers())throw new SecurityException("FORBIDDEN");if(!actor.task(id)||!nodeAllowed(actor))throw new NoSuchElementException("TASK_NOT_FOUND");if(!skipRecoveryEnabled())throw new Conflict("SKIP_DISABLED");return require(id);
    }
    Map<String,Object> correctionPreview(TaskRequest request,AccessControl.Principal actor)throws Exception{
        String id=request.taskId,authority;
        TaskDefinition definition;
        io.github.rivomesh.recovery.FailureEvidence.Scope scope;
        synchronized(this){
            definition=recoveryRead(id,actor).config;
            Control task=registry.tasks.get(id);
            if(!task.revision.equals(request.revision))throw new Conflict("REVISION_CHANGED");
            if(!"PAUSED".equals(task.desired))throw new Conflict("CORRECTION_REQUIRES_PIPELINE_PAUSED");
            if(task.operations.stream().anyMatch(o->"PENDING".equals(o.status)))throw new Conflict("OPERATION_PENDING");
            authority=accounts().revision;
            scope=failureEvidenceScope(id);
        }
        boolean schema=request.kind==TaskRequest.Kind.CORRECTION_SCHEMA;
        Map<String,Object> result;
        try{
            result=backend.correction(definition,failureEvidenceDirectory(id),scope,request.correction,
                    schema,null,actor.id,request.subscriptionId,request.errorCount,()->false);
        }catch(IllegalArgumentException|IllegalStateException failure){
            String safe=safeCode(failure);
            if(safe.startsWith("CORRECTION_")||safe.startsWith("COMPENSATION_")||safe.startsWith("FAILURE_")
                    ||safe.startsWith("REPAIR_")||safe.startsWith("SINK_")||"ERROR_GENERATION_CHANGED".equals(safe))
                throw new Conflict(safe);
            throw failure;
        }
        synchronized(this){
            if(recoveryRead(id,actor).config!=definition||!registry.tasks.get(id).revision.equals(request.revision))
                throw new Conflict("REVISION_CHANGED");
            if(!Objects.equals(authority,accounts().revision))throw new SecurityException("FORBIDDEN");
            AuditStore.Event event=new AuditStore.Event();
            event.kind="CORRECTION_REVIEW";
            event.action=schema?"READ_CORRECTION_SCHEMA":"READ_CORRECTION_PREVIEW";
            event.taskId=id;event.subjectId=request.correction.evidenceId;
            event.operationHash=String.valueOf(result.getOrDefault("hash",request.correction.evidenceHash));
            event.actorId=actor.id;event.actorRole=actor.role.name();event.status="RESPONSE_PREPARED";
            appendAudit(event);return result;
        }
    }
    Map<String,Object> skipPlan(String id,String plan,boolean nativeProof,AccessControl.Principal actor)throws Exception{
        TaskDefinition definition;String authority;
        synchronized(this){definition=recoveryRead(id,actor).config;authority=accounts().revision;}
        Map<String,Object> result=backend.skipPlan(definition,plan,nativeProof);
        synchronized(this){if(recoveryRead(id,actor).config!=definition)throw new Conflict("REVISION_CHANGED");if(!Objects.equals(authority,accounts().revision))throw new SecurityException("FORBIDDEN");AuditStore.Event event=new AuditStore.Event();event.kind="SKIP_PLAN_READ";event.action=nativeProof?"READ_SKIP_NATIVE_PROOF":"READ_SKIP_PLAN";event.taskId=id;event.subjectId=plan;event.operationHash=String.valueOf(result.get("planHash"));event.actorId=actor.id;event.actorRole=actor.role.name();event.status="RESPONSE_PREPARED";appendAudit(event);return result;}
    }
    Map<String,Object> gapVerificationPlan(String id,String plan,AccessControl.Principal actor)throws Exception{
        TaskDefinition definition;String authority;
        synchronized(this){definition=recoveryRead(id,actor).config;authority=accounts().revision;}
        Map<String,Object> result=backend.gapVerificationPlan(definition,plan);
        synchronized(this){if(recoveryRead(id,actor).config!=definition)throw new Conflict("REVISION_CHANGED");if(!Objects.equals(authority,accounts().revision))throw new SecurityException("FORBIDDEN");AuditStore.Event event=new AuditStore.Event();event.kind="GAP_VERIFICATION_READ";event.action="READ_GAP_VERIFICATION";event.taskId=id;event.subjectId=plan;event.operationHash=String.valueOf(result.get("hash"));event.actorId=actor.id;event.actorRole=actor.role.name();event.status="RESPONSE_PREPARED";appendAudit(event);return result;}
    }
    Map<String,Object> recoveryPage(String id,String subscription,String cursor,int limit,boolean gaps,AccessControl.Principal actor)throws Exception{
        TaskDefinition definition;String authority;
        synchronized(this){definition=recoveryRead(id,actor).config;authority=accounts().revision;}
        Map<String,Object> result=backend.recoveryPage(definition,subscription,cursor,limit,gaps);
        synchronized(this){if(recoveryRead(id,actor).config!=definition)throw new Conflict("REVISION_CHANGED");if(!Objects.equals(authority,accounts().revision))throw new SecurityException("FORBIDDEN");AuditStore.Event event=new AuditStore.Event();event.kind=gaps?"DATA_GAPS_READ":"SKIP_PLANS_READ";event.action=gaps?"READ_DATA_GAPS":"READ_SKIP_PLANS";event.taskId=id;event.subjectId=subscription;event.actorId=actor.id;event.actorRole=actor.role.name();event.status="RESPONSE_PREPARED";appendAudit(event);return result;}
    }
    Map<String,Object> validationReports(String id,String after,int limit,AccessControl.Principal actor)throws Exception{
        return validationReports(id,after,limit,actor,null);
    }
    Map<String,Object> validationReports(String id,String after,int limit,AccessControl.Principal actor,
                                              HandoffEvidenceAdoption.Receipt authorized)throws Exception{
        TaskDefinition definition;
        Path workspace,live=null;
        synchronized(this){
            ensureOpen();
            currentActor(actor);
            if(actor==null||!actor.task(id)||!nodeAllowed(actor))throw new NoSuchElementException("TASK_NOT_FOUND");
            definition=require(id).config;
            workspace=reportsForRead(id,null,actor,authorized);
            if(!workspace.equals(reports(id))&&registry.tasks.get(id).recipientStart!=null)live=reports(id);
        }
        if(definition.pipeline==null)throw new Conflict("VALIDATION_V3_REQUIRED");
        Map<String,Object> page=io.github.rivomesh.validation.ValidationStore.catalog(workspace,live,after,limit);
        synchronized(this){
            ensureOpen();
            currentActor(actor);
            if(definition!=require(id).config)throw new Conflict("REVISION_CHANGED");
            AuditStore.Event event=new AuditStore.Event();
            event.kind="VALIDATION_CATALOG_READ";event.action="READ_VALIDATION_CATALOG";event.taskId=id;
            event.actorId=actor.id;event.actorRole=actor.role.name();event.status="RESPONSE_PREPARED";
            appendAudit(event);
        }
        return page;
    }
    Map<String,Object> validationReport(String id,String reportId,AccessControl.Principal actor)throws Exception{
        return validationReport(id,reportId,actor,null);
    }
    synchronized Map<String,Object> validationReport(String id,String reportId,AccessControl.Principal actor,
                                              HandoffEvidenceAdoption.Receipt authorized)throws Exception{
        currentActor(actor);if(actor==null||!actor.task(id))throw new NoSuchElementException("TASK_NOT_FOUND");Entry entry=require(id);
        if(reportId==null||!UUID.fromString(reportId).toString().equals(reportId))throw new IllegalArgumentException("VALIDATION_ID_INVALID");Map<String,Object> result=backend.validationReport(entry.config,reportsForRead(id,reportId,actor,authorized),reportId);
        AuditStore.Event event=new AuditStore.Event();event.kind="VALIDATION_REPORT_READ";event.action="READ_VALIDATION_REPORT";event.taskId=id;event.subjectId=reportId;event.actorId=actor.id;event.actorRole=actor.role.name();event.status="RESPONSE_PREPARED";appendAudit(event);return result;
    }
    Map<String,Object> validationStorage(String id,String reportId,AccessControl.Principal actor)throws Exception{
        return validationStorage(id,reportId,actor,null);
    }
    synchronized Map<String,Object> validationStorage(String id,String reportId,AccessControl.Principal actor,
                                              HandoffEvidenceAdoption.Receipt authorized)throws Exception{
        ensureOpen();currentActor(actor);
        if(actor==null||!actor.administers())throw new SecurityException("FORBIDDEN");
        if(!actor.task(id)||!nodeAllowed(actor))throw new NoSuchElementException("TASK_NOT_FOUND");
        if(require(id).config.pipeline==null)throw new Conflict("VALIDATION_V3_REQUIRED");
        Map<String,Object> result;
        try{
            Path workspace=reportsForRead(id,reportId,actor,authorized);
            result=io.github.rivomesh.validation.ValidationStore.storage(workspace,reportId);
            if(!workspace.equals(reports(id)))result.put("adoptedReadOnly",true);
            ValidationRetention.Review retained=ValidationRetention.observe(workspace,reportId);
            if(config.validationRetentionMinimumDays>0||retained!=null)result.put("retentionMinimumDays",config.validationRetentionMinimumDays);
            if(retained!=null)result.put("retention",retained);
            if(workspace.equals(reports(id))&&validationArchiveRoot()!=null)result.put("archiveEnabled",true);
            if(workspace.equals(reports(id))&&config.validationArchiveReclaim)result.put("reclaimEnabled",true);
            ValidationArchive.Seal archive=ValidationArchive.observe(workspace.resolve(reportId),reportId);
            if(archive!=null){
                ValidationArchive.Scope scope=validationArchiveScope(id,reportId,true);
                if(!scope.equals(archive.scope()))throw new Conflict("VALIDATION_ARCHIVE_SCOPE_INVALID");
                result.put("archive",Map.of("id",archive.archiveId(),"archivedAt",archive.archivedAt(),
                        "actorId",archive.actorId(),"sha256",ValidationArchive.digest(archive),
                        "bytes",archive.files().values().stream().mapToLong(ValidationArchive.FileSeal::bytes).sum()));
            }
        }
        catch(io.github.rivomesh.SyncFailure unavailable){throw new Conflict(unavailable.code);}
        AuditStore.Event event=new AuditStore.Event();
        event.kind="VALIDATION_STORAGE_READ";event.action="READ_VALIDATION_STORAGE";event.taskId=id;event.subjectId=reportId;
        event.actorId=actor.id;event.actorRole=actor.role.name();event.status="RESPONSE_PREPARED";appendAudit(event);
        return result;
    }
    private Path validationArchiveRoot(){return config.validationArchiveDirectory==null?null:Paths.get(config.validationArchiveDirectory);}
    private ValidationArchive.Scope validationArchiveScope(String task,String report,boolean existing)throws Exception{
        if(existing&&!Files.isRegularFile(statePath.getParent().resolve("owner-directory-id"),LinkOption.NOFOLLOW_LINKS))
            throw new Conflict("OWNER_DIRECTORY_REQUIRED");
        return new ValidationArchive.Scope(task,ownerDirectoryIdentity(),report);
    }
    private void authorizeValidationMaintenance(Operation pending){
        AccountDirectory.State access=accounts();AccountDirectory.User user=access.users.get(pending.actorId);
        if(!Objects.equals(pending.failureActorRevision,access.revision)||user==null||!user.enabled
                ||user.deleted||user.role!=PlatformConfig.Role.ADMIN)throw new Conflict("FORBIDDEN");
    }
    private void authorizeKafkaReview(String task,Operation pending){
        if(!failureReviewEnabled())throw new Conflict("FAILURE_REVIEW_DISABLED");
        AccountDirectory.State access=accounts();
        AccountDirectory.User user=access.users.get(pending.actorId);
        if(!Objects.equals(pending.failureActorRevision,access.revision)||user==null||!user.enabled||user.deleted
                ||user.role!=PlatformConfig.Role.ADMIN||user.taskIds!=null&&!user.taskIds.contains(task)
                ||user.nodeIds!=null&&!user.nodeIds.contains(nodeId()))
            throw new Conflict("FORBIDDEN");
        if(!"PAUSED".equals(registry.tasks.get(task).desired))
            throw new Conflict("KAFKA_RECOVERY_REQUIRES_PIPELINE_PAUSED");
    }
    private void requireArchiveReclaim(String taskId,String currentRequest){
        if(!config.validationArchiveReclaim)throw new Conflict("VALIDATION_ARCHIVE_RECLAIM_DISABLED");
        Entry entry=require(taskId);
        Control task=registry.tasks.get(taskId);
        TaskWorker worker=entry.worker;
        if(!"STOPPED".equals(task.desired)||(worker!=null&&worker.alive()))
            throw new Conflict("VALIDATION_ARCHIVE_RECLAIM_REQUIRES_STOPPED");
        if(task.operations.stream().anyMatch(op->"PENDING".equals(op.status)&&!op.id.equals(currentRequest)))
            throw new Conflict("OPERATION_PENDING");
    }
    private synchronized void auditArchiveReclaim(String taskId,Operation pending)throws Exception{
        ensureOpen();
        authorizeValidationMaintenance(pending);
        requireArchiveReclaim(taskId,pending.id);
        AuditStore.Event event=new AuditStore.Event();event.kind="VALIDATION_ARCHIVE_RECLAIM_APPROVED";
        event.taskId=taskId;event.subjectId=pending.validationArchive.reportId();event.action=pending.action;
        event.actorId=pending.actorId;event.actorRole=pending.actorRole;event.status="APPROVED";
        event.clientRequestHash=AuditStore.hash(pending.id);event.operationHash=pending.validationArchive.expectedArchiveSha256();
        appendAudit(event);
    }
    private static String validationMaintenanceSignature(TaskRequest request)throws Exception{
        return digest(request.action+"\n"+request.taskId+"\n"+request.revision+"\n"
                +Model.JSON.writeValueAsString(request.reviewValidationRetention()?request.validationRetention:request.validationArchive));
    }
    synchronized Map<String,Object> validationMaintenance(TaskRequest request,AccessControl.Principal actor)throws Exception{
        ensureOpen();currentActor(actor);
        if(actor==null||!actor.administers())throw new SecurityException("FORBIDDEN");
        if(!actor.task(request.taskId))throw new NoSuchElementException("TASK_NOT_FOUND");
        String signature=validationMaintenanceSignature(request);
        if(replay(request.requestId,signature,actor)!=null)return view(request.taskId);
        if(request.reviewValidationRetention()){
            if(config.validationRetentionMinimumDays==0)throw new Conflict("VALIDATION_RETENTION_REVIEW_DISABLED");
            if(request.validationRetention.minimumDays()<config.validationRetentionMinimumDays)
                throw new Conflict("VALIDATION_RETENTION_MINIMUM_NOT_MET");
        }else if(validationArchiveRoot()==null)throw new Conflict("VALIDATION_ARCHIVE_DISABLED");
        if(ValidationArchive.RECLAIM.equals(request.action))requireArchiveReclaim(request.taskId,request.requestId);
        if(require(request.taskId).config.pipeline==null)throw new Conflict("VALIDATION_V3_REQUIRED");
        Control current=registry.tasks.get(request.taskId);
        if(!Objects.equals(current.revision,request.revision))throw new Conflict("REVISION_CHANGED");
        if(current.operations.stream().anyMatch(operation->"PENDING".equals(operation.status)))throw new Conflict("OPERATION_PENDING");
        Registry next=copy();Control state=next.tasks.get(request.taskId);
        Operation operation=new Operation();operation.id=request.requestId;operation.action=request.action;
        operation.actorId=actor.id;operation.actorRole=actor.role.name();operation.failureActorRevision=accounts().revision;
        operation.validationRetention=request.validationRetention;operation.validationArchive=request.validationArchive;
        state.operations.add(operation);
        while(state.operations.size()>40)state.operations.remove(0);
        state.revision=UUID.randomUUID().toString();
        receipt(next,request.requestId,request.taskId,signature,actor);
        persist(next);
        return view(request.taskId);
    }
    Map<String,Object> validationDifferences(String id,String reportId,String target,String table,String after,int limit,String identity,AccessControl.Principal actor)throws Exception{
        return validationDifferences(id,reportId,target,table,after,limit,identity,actor,null);
    }
    synchronized Map<String,Object> validationDifferences(String id,String reportId,String target,String table,String after,int limit,String identity,AccessControl.Principal actor,
                                              HandoffEvidenceAdoption.Receipt authorized)throws Exception{
        currentActor(actor);if(actor==null||!actor.administers())throw new SecurityException("FORBIDDEN");if(!actor.task(id))throw new NoSuchElementException("TASK_NOT_FOUND");Entry entry=require(id);
        if(reportId==null||!UUID.fromString(reportId).toString().equals(reportId)||target==null||table==null)throw new IllegalArgumentException("VALIDATION_DIFF_SCOPE_INVALID");
        Map<String,Object> result=backend.validationDifferences(entry.config,reportsForRead(id,reportId,actor,authorized),reportId,target,table,after,limit,identity);
        AuditStore.Event event=new AuditStore.Event();event.kind="VALIDATION_DIFFERENCE_READ";event.action=identity==null?"READ_VALIDATION_DIFFERENCES":"READ_VALIDATION_VALUES";event.taskId=id;event.subjectId=reportId;event.operationHash=AuditStore.hash(target+"\n"+table+"\n"+(identity==null?after:identity));event.actorId=actor.id;event.actorRole=actor.role.name();event.status="RESPONSE_PREPARED";appendAudit(event);return result;
    }
    synchronized Map<String,Object> repairPlan(String id,String report,String plan,AccessControl.Principal actor)throws Exception{
        currentActor(actor);if(actor==null||!actor.administers())throw new SecurityException("FORBIDDEN");if(!actor.task(id))throw new NoSuchElementException("TASK_NOT_FOUND");
        if(report==null||plan==null||!UUID.fromString(report).toString().equals(report)||!UUID.fromString(plan).toString().equals(plan))throw new IllegalArgumentException("REPAIR_REQUEST_INVALID");Entry entry=require(id);Map<String,Object> result=backend.repairPlan(entry.config,reports(id),report,plan);
        AuditStore.Event event=new AuditStore.Event();event.kind="REPAIR_PLAN_READ";event.action="READ_REPAIR_PLAN";event.taskId=id;event.subjectId=plan;event.operationHash=String.valueOf(result.get("hash"));event.actorId=actor.id;event.actorRole=actor.role.name();event.status="RESPONSE_PREPARED";appendAudit(event);return result;
    }
    private void ensureOpen(){if(closed)throw new Conflict("CONTROLLER_STOPPING");}
    public static String safeCode(Throwable error) {
        if(error instanceof Conflict)return error.getMessage();
        if(error instanceof SyncFailure)return ((SyncFailure)error).code;
        if((error instanceof IllegalStateException||error instanceof IllegalArgumentException)&&error.getMessage()!=null&&error.getMessage().matches("(?:VALIDATION|REPAIR|FAILURE|SKIP|SINK|GAP|COMPENSATION|CORRECTION|KAFKA_RECOVERY|KAFKA_HISTORY_ORIGIN|MYSQL_DDL|ORACLE_DDL|POSTGRESQL_TRUNCATE)_[A-Z0-9_]+"))return error.getMessage();
        if(error instanceof IllegalStateException&&"POSTGRESQL_PUBLICATION_TRUNCATE_REQUIRED".equals(error.getMessage()))
            return error.getMessage();
        if("ERROR_GENERATION_CHANGED".equals(error.getMessage()))return "ERROR_GENERATION_CHANGED";
        String message=error.getMessage();
        if(message!=null&&(error instanceof IllegalStateException||error instanceof IOException)
                &&("SOURCE_REVIEW_STALE".equals(message)||message.matches("CAPTURE_EXCLUSION_[A-Z0-9_]+")||message.matches("MYSQL_BINLOG_(?:CONTENT_REVIEW_UNAVAILABLE|EVIDENCE_[A-Z0-9_]+)")))
            return message;
        if(Arrays.asList("CONFIG_VERSION_CORRUPT","CONFIG_VERSION_INVALID","JOURNAL_IDENTITY_MISMATCH","SUBSCRIPTION_MIGRATION_REQUIRED","DESTINATION_ALREADY_OWNED","WORKER_ENVIRONMENT_DENIED").contains(error.getMessage()))return error.getMessage();
        for(Throwable e=error;e!=null;e=e.getCause())if(e instanceof SQLException sql) {
            if(sql instanceof JdbcConnections.DriverFailure)return sql.getMessage();
            return "SQL_"+(sql.getSQLState()==null?"UNKNOWN":sql.getSQLState())+"_"+sql.getErrorCode();
        }
        return error instanceof IllegalArgumentException?"CONFIG_INVALID":error instanceof IOException?"STORAGE_ERROR":"CONTROL_FAILED";
    }
    @Override public void close() throws Exception {
        boolean recovering;
        synchronized(this){
            if(closed)return;
            closed=true;
            recovering=!recoveryCancellations.isEmpty();
            recoveryCancellations.values().forEach(cancellation->cancellation.set(true));
        }
        for(Entry e:entries.values())synchronized(e){if(e.worker!=null)e.worker.requestStop();}
        scheduler.shutdownNow();controls.shutdown();
        // The recovery thread holds a journal fence, possibly on an embedded H2 FileChannel.
        if(recovering)validations.shutdown();else validations.shutdownNow();
        boolean terminated=controls.awaitTermination(20,TimeUnit.SECONDS);
        if(!terminated){controls.shutdownNow();terminated=controls.awaitTermination(10,TimeUnit.SECONDS);}
        terminated=validations.awaitTermination(10,TimeUnit.SECONDS)&&terminated;
        Exception failure=null;
        for(Entry e:entries.values())try{stop(e);}catch(Exception ex){failure=ex;}
        for(Entry e:entries.values())try{e.config.closeLocalJournal();}catch(Exception ex){failure=ex;}
        if(!terminated)throw new IOException("CONTROL_SHUTDOWN_INCOMPLETE");
        try{flushAudit();AuditStore.Event stopped=new AuditStore.Event();stopped.kind="AGENT".equals(nodeRole())?"AGENT_STOPPED":"CONTROLLER_STOPPED";stopped.status=failure==null?"STOPPED":"STOP_FAILED";appendAudit(stopped);}catch(IOException ex){failure=ex;}
        try{audit.close();}catch(IOException ex){failure=ex;}
        lock.release();lockChannel.close();if(failure!=null)throw failure;
    }
}
